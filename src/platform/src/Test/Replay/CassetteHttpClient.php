<?php

/*
 * This file is part of the Symfony package.
 *
 * (c) Fabien Potencier <fabien@symfony.com>
 *
 * For the full copyright and license information, please view the LICENSE
 * file that was distributed with this source code.
 */

namespace Symfony\AI\Platform\Test\Replay;

use Symfony\AI\Platform\Exception\InvalidArgumentException;
use Symfony\Component\HttpClient\MockHttpClient;
use Symfony\Component\HttpClient\Response\MockResponse;
use Symfony\Contracts\HttpClient\HttpClientInterface;
use Symfony\Contracts\HttpClient\ResponseInterface;
use Symfony\Contracts\HttpClient\ResponseStreamInterface;

/**
 * An {@see HttpClientInterface} that records real HTTP responses to an {@see HttpCassette} and
 * replays them offline. Pass it to any bridge `Factory` (which accepts a `?HttpClientInterface`)
 * so the real Contract, ModelClient and ResultConverter run end-to-end against recorded bytes.
 *
 * By default the mode follows the cassette file (override with the explicit `$record` argument):
 *  - record (cassette missing, + a real client): performs the live request, persists status/headers/body
 *    (secrets redacted), and returns a buffered response identical to what replay will serve;
 *  - replay (cassette exists): serves the next recorded interaction (FIFO).
 *
 * Binary response bodies are the exception to "identical": they are elided to a metadata stub in the
 * cassette, so record hands the caller the real bytes while replay serves a small placeholder body.
 *
 * Delete the cassette to re-record. Requires `symfony/http-client` (the `MockHttpClient`/`MockResponse` classes).
 *
 * @author Johannes Wachter <johannes@sulu.io>
 */
final class CassetteHttpClient implements HttpClientInterface
{
    /**
     * Response headers describing the live transfer: they do not survive re-framing through the mock
     * transport - a recorded `content-length` or `gzip` encoding would contradict the replayed body.
     */
    private const STRIPPED_RESPONSE_HEADERS = ['content-length', 'content-encoding', 'transfer-encoding', 'connection'];

    /**
     * The chunk size a callable request body is asked for, mirroring the HTTP client's own.
     */
    private const BODY_CHUNK_SIZE = 16372;

    /**
     * The largest iterable or callable request body that is read into memory to be signed.
     */
    private const MAX_MATERIALIZED_BODY = 16 * 1024 * 1024;

    private readonly bool $record;

    private readonly MockHttpClient $replayClient;

    /**
     * @param bool|null $record whether to record (`true`) or replay (`false`); defaults to recording
     *                          when the cassette file does not exist yet and replaying otherwise
     */
    public function __construct(
        private readonly HttpCassette $cassette,
        private readonly ?HttpClientInterface $realClient = null,
        ?bool $record = null,
    ) {
        $this->record = $record ?? !$cassette->exists();

        if ($this->record && null === $realClient) {
            throw new InvalidArgumentException('Recording requires a real HttpClientInterface to delegate to; pass one as the second argument.');
        }

        $this->replayClient = new MockHttpClient();
    }

    /**
     * @param array<string, mixed> $options
     */
    public function request(string $method, string $url, array $options = []): ResponseInterface
    {
        $streamed = self::isStreamedBody($options['body'] ?? null);
        $options = self::materializeStreamedBody($options);

        if (!$this->record) {
            return self::toMockClientResponse($this->cassette->nextFor($method, $url, $options), $method, $url, $options);
        }

        // A string body is framed with Content-Length where a streamed one is sent chunked.
        $liveOptions = $streamed ? ['body' => self::chunkedBody($options['body'])] + $options : $options;

        // AWS credential providers use the configured transport to contact SSO, STS, ECS or IMDS.
        // Those exchanges authenticate the inference request but are not part of it: never persist
        // their credential-bearing responses or consume a replay interaction for them.
        if (self::isAwsCredentialRequest($url)) {
            return $this->realClient->request($method, $url, $liveOptions);
        }

        $response = $this->realClient->request($method, $url, $liveOptions);

        $status = $response->getStatusCode();
        $headers = $response->getHeaders(false);
        $body = $response->getContent(false);
        $bodyFormat = self::detectBodyFormat($headers, $body);

        $this->cassette->record($method, $url, $options, $status, $headers, $body, $bodyFormat);

        // Re-issue the recorded bytes through a MockHttpClient so the caller reads exactly what
        // replay will serve (a bare MockResponse cannot be consumed on its own). The request body
        // is left out: the response is already decided and the mock transport never sends one.
        return self::toMockClientResponse(['status' => $status, 'headers' => $headers, 'body' => $body, 'body_format' => $bodyFormat], $method, $url, array_diff_key($options, ['body' => true, 'json' => true]));
    }

    public function stream(ResponseInterface|iterable $responses, ?float $timeout = null): ResponseStreamInterface
    {
        return $this->replayClient->stream($responses, $timeout);
    }

    /**
     * @param array<string, mixed> $options
     */
    public function withOptions(array $options): static
    {
        return new self($this->cassette, $this->realClient?->withOptions($options), $this->record);
    }

    /**
     * Whether a request body is one the client streams rather than sends as it stands.
     */
    private static function isStreamedBody(mixed $body): bool
    {
        return $body instanceof \Traversable || $body instanceof \Closure;
    }

    /**
     * Turns an iterable or callable request body into the bytes it will send.
     *
     * The HTTP client contract allows a body to be a `Traversable` or a `Closure` as well as a
     * string or a stream; the multipart uploads of the ElevenLabs and EdenAI bridges pass the
     * generator of `FormDataPart::bodyToIterable()`. Neither shape survives being signed or
     * stored, because `json_encode()` renders both as `{}`.
     *
     * A streamed body can only be read once, so it is read here, before {@see HttpCassette} and
     * the live request are given the options. The signature needs those bytes on record and on
     * replay alike, so the read is bounded by {@see MAX_MATERIALIZED_BODY}: a larger upload
     * belongs in a stream resource, which the cassette stubs without reading.
     *
     * @param array<string, mixed> $options
     *
     * @return array<string, mixed>
     */
    private static function materializeStreamedBody(array $options): array
    {
        $body = $options['body'] ?? null;

        if ($body instanceof \Closure) {
            $reflection = new \ReflectionFunction($body);
            $body = $reflection->isGenerator() ? $body(self::BODY_CHUNK_SIZE) : self::chunksOf($body);
        }

        if (!$body instanceof \Traversable) {
            return $options;
        }

        $chunks = '';
        foreach ($body as $chunk) {
            $chunks .= $chunk;

            if (\strlen($chunks) > self::MAX_MATERIALIZED_BODY) {
                throw new InvalidArgumentException(\sprintf('The "body" option streams more than %d bytes, which a cassette cannot sign; pass a stream resource instead.', self::MAX_MATERIALIZED_BODY));
            }
        }

        $options['body'] = $chunks;

        return $options;
    }

    /**
     * Re-emits materialized bytes as the HTTP client reads a callable body.
     */
    private static function chunkedBody(string $body): \Closure
    {
        $offset = 0;

        return static function (int $size) use ($body, &$offset): string {
            $chunk = substr($body, $offset, max(0, $size));
            $offset += \strlen($chunk);

            return $chunk;
        };
    }

    /**
     * A callable body is read the way the HTTP client reads it: called with a chunk size until it
     * returns the empty string.
     *
     * @return \Generator<int, string>
     */
    private static function chunksOf(\Closure $body): \Generator
    {
        while (true) {
            // Same contract as CurlHttpClient::readRequestBody(): a non-string is an error, not an end.
            if (!\is_string($chunk = $body(self::BODY_CHUNK_SIZE))) {
                throw new InvalidArgumentException(\sprintf('The return value of the "body" option callback must be a string, "%s" returned.', get_debug_type($chunk)));
            }

            if ('' === $chunk) {
                return;
            }

            yield $chunk;
        }
    }

    /**
     * @param array<string, list<string>> $headers
     *
     * @return 'json'|'sse'|'binary'
     */
    private static function detectBodyFormat(array $headers, string $body): string
    {
        $contentType = $headers['content-type'][0] ?? '';

        if (str_contains($contentType, 'text/event-stream')) {
            return 'sse';
        }

        if (str_starts_with($body, 'data:') || str_starts_with($body, 'event:')) {
            return 'sse';
        }

        foreach (['image/', 'audio/', 'video/', 'application/octet-stream', 'application/pdf'] as $binaryType) {
            if (str_starts_with($contentType, $binaryType)) {
                return 'binary';
            }
        }

        if (str_contains($body, "\0")) {
            return 'binary';
        }

        return 'json';
    }

    private static function isAwsCredentialRequest(string $url): bool
    {
        $host = parse_url($url, \PHP_URL_HOST);
        if (!\is_string($host)) {
            return false;
        }

        // IMDS, the ECS task-role endpoint and EKS Pod Identity all answer on link-local addresses.
        if (\in_array($host, ['169.254.169.254', '169.254.170.2', '169.254.170.23', 'fd00:ec2::254'], true)) {
            return true;
        }

        // A container credential provider can be pointed at an arbitrary host through
        // AWS_CONTAINER_CREDENTIALS_FULL_URI, which no host pattern can anticipate.
        $fullUri = $_SERVER['AWS_CONTAINER_CREDENTIALS_FULL_URI'] ?? null;
        if (\is_string($fullUri) && $host === parse_url($fullUri, \PHP_URL_HOST)) {
            return true;
        }

        // Both the commercial and the China partition, whose hosts end in ".amazonaws.com.cn".
        if (!str_ends_with($host, '.amazonaws.com') && !str_ends_with($host, '.amazonaws.com.cn')) {
            return false;
        }

        if ('sts.amazonaws.com' === $host) {
            return true;
        }

        foreach (['sts.', 'portal.sso.', 'oidc.'] as $prefix) {
            if (str_starts_with($host, $prefix)) {
                return true;
            }
        }

        return false;
    }

    /**
     * @param array{status: int, headers: array<string, list<string>|string>, body: mixed, body_format?: 'json'|'sse'|'binary', body_size?: int} $recorded
     */
    private static function toMockResponse(array $recorded): MockResponse
    {
        $body = $recorded['body'];

        // A binary body is elided to a metadata stub on record (see HttpCassette), so replay
        // serves a small deterministic placeholder instead of the original bytes. During
        // recording the body is still present and the caller receives the real bytes - the
        // one case where a record run can produce different output than its replay.
        if (null === $body && 'binary' === ($recorded['body_format'] ?? 'json')) {
            $body = \sprintf('[%d bytes of binary body elided by the cassette]', $recorded['body_size'] ?? 0);
        }

        if (!\is_string($body)) {
            $body = json_encode($body, \JSON_THROW_ON_ERROR);
        }

        $headers = $recorded['headers'];
        foreach ($headers as $name => $values) {
            if (\in_array(strtolower($name), self::STRIPPED_RESPONSE_HEADERS, true)) {
                unset($headers[$name]);
            }
        }

        // A cassette recorded before this key existed replays as JSON, which is what it was.
        if ('sse' === ($recorded['body_format'] ?? 'json') && !isset($headers['content-type'])) {
            $headers['content-type'] = ['text/event-stream'];
        }

        return new MockResponse($body, [
            'http_code' => $recorded['status'],
            'response_headers' => self::flattenHeaders($headers),
        ]);
    }

    /**
     * @param array{status: int, headers: array<string, list<string>|string>, body: mixed, body_format?: 'json'|'sse'|'binary', body_size?: int} $recorded
     * @param array<string, mixed>                                                                                                               $options
     */
    private static function toMockClientResponse(array $recorded, string $method, string $url, array $options): ResponseInterface
    {
        return (new MockHttpClient(self::toMockResponse($recorded)))->request($method, $url, $options);
    }

    /**
     * @param array<string, list<string>|string> $headers
     *
     * @return list<string>
     */
    private static function flattenHeaders(array $headers): array
    {
        $flat = [];
        foreach ($headers as $name => $values) {
            foreach ((array) $values as $value) {
                $flat[] = $name.': '.$value;
            }
        }

        return $flat;
    }
}
