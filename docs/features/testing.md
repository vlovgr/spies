# Testing

Use @:api(spies.TestMemcached) to test code which uses @:api(spies.Memcached), without having to run a Memcached server. It is available in the core module, stores values in-memory, and supports expiry like Memcached.

As an example, we define a function which counts visits to a page.

```scala mdoc:silent
import cats.effect.IO
import scala.concurrent.duration.*
import spies.Memcached

def visit(memcached: Memcached[IO], page: String): IO[Int] =
  memcached.updateAndGet[Int](s"visits:$page", 1.hour)(_.fold(1)(_ + 1))
```

Since `TestMemcached` is a `Memcached`, we can use it with the function. There is also `cached`, which returns the entries that have not yet expired.

```scala mdoc:silent
import spies.TestMemcached

val test: IO[(Int, Set[String])] =
  for {
    memcached <- TestMemcached.empty[IO]
    _ <- visit(memcached, "home")
    visits <- visit(memcached, "home")
    cached <- memcached.cached
  } yield (visits, cached.keySet)
```

```scala mdoc:to-string
import cats.effect.unsafe.implicits.global

test.unsafeRunSync()
```

Updates are always atomic with `TestMemcached`, so there are no [retries](updating.md#retries).
