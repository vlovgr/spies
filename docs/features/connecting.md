# Connecting

Use `Memcached.apply` to connect to one or more servers, with addresses separated by commas or whitespace. This returns a `Resource` with a @:api(spies.Memcached) instance, and connections are closed after use.

```scala mdoc:silent
import cats.effect.IO
import cats.effect.Resource
import spies.Memcached

val memcached: Resource[IO, Memcached[IO]] =
  Memcached[IO]("cache1.example.com:11211, cache2.example.com:11211")
```

There are several functions for connecting, listed in the following table.

| Function              | Description                                                                     |
| --------------------- | ------------------------------------------------------------------------------- |
| `Memcached.apply`     | Same as `Memcached.ascii`                                                       |
| `Memcached.ascii`     | Connects using the ASCII protocol                                               |
| `Memcached.binary`    | Connects using the binary protocol                                              |
| `Memcached.builder`   | Connects using [custom settings](#custom-settings)                              |
| `Memcached.ketama`    | Connects using the ASCII protocol and [consistent hashing](#consistent-hashing) |
| `Memcached.localhost` | Connects to `localhost:11211` using the ASCII protocol                          |

The functions also accept a @:api(spies.CasRetryPolicy), which decides how [failed updates are retried](updating.md#retries).

## Consistent Hashing

When connecting to multiple servers, a hash of the key decides which server is used. By default, most keys end up mapping to different servers when servers are added or removed. Use `Memcached.ketama` for the [Ketama](https://www.last.fm/user/RJ/journal/2007/04/10/rz_libketama_-_a_consistent_hashing_algo_for_memcache_clients) consistent hashing algorithm, where only a small proportion of keys end up mapping to different servers.

```scala mdoc:compile-only
Memcached.ketama[IO]("cache1.example.com:11211, cache2.example.com:11211")
```

## Auto Discovery

Amazon ElastiCache clusters support [auto discovery](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/AutoDiscovery.html), where servers are discovered using a configuration endpoint. Auto discovery is used when connecting to a single address where the host name contains `.cfg.`, which is the case for configuration endpoints.

```scala mdoc:compile-only
Memcached.ketama[IO]("example.abc123.cfg.euw1.cache.amazonaws.com:11211")
```

If the configuration endpoint has a different host name, for example when using a DNS alias, auto discovery can be enabled by setting the client mode.

```scala mdoc:compile-only
import net.spy.memcached.ClientMode

Memcached.builder[IO]("cache.example.com:11211")(
  _.setClientMode(ClientMode.Dynamic)
)
```

## Custom Settings

Use `Memcached.builder` to change settings of the underlying [client](https://github.com/awslabs/aws-elasticache-cluster-client-memcached-for-java). Following is an example which enables TLS, where we also have to specify the host name to verify.

```scala mdoc:compile-only
import javax.net.ssl.SSLContext

Memcached.builder[IO]("cache.example.com:11211")(
  _.setSSLContext(SSLContext.getDefault)
    .setHostnameForTlsVerification("cache.example.com")
)
```

To use an existing client, there is `Memcached.fromClient`, which leaves it up to you to shut down the client.
