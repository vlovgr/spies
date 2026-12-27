# Introduction

In the introduction we briefly cover how to store and update values in Memcached.

1. We start by connecting to a local Memcached server.
2. Then we set and get values, and specify when they expire.
3. Finally, we update values without losing concurrent updates.

## Connecting to Memcached

We begin by using `Memcached.localhost` to connect to a local Memcached server. This returns a `Resource` with a @:api(spies.Memcached) instance, so the connection is closed after use. Following is an example which sets a value that expires after 10 seconds, and then gets the value.

```scala mdoc:compile-only
import cats.effect.IO
import cats.effect.IOApp
import scala.concurrent.duration.*
import spies.Memcached

object Main extends IOApp.Simple {
  def run: IO[Unit] =
    Memcached.localhost[IO].use { memcached =>
      for {
        _ <- memcached.set("key", "value", 10.seconds)
        value <- memcached.get[String]("key")
        _ <- IO.println(value)
      } yield ()
    }
}
```

For more details on how to connect, see the page on [connecting](features/connecting.md).

## Storing Values

To show results without a running server, we use the in-memory @:api(spies.TestMemcached) for the remaining examples.

```scala mdoc:silent
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import spies.Memcached
import spies.TestMemcached

val memcached: Memcached[IO] =
  TestMemcached.empty[IO].unsafeRunSync()
```

@:callout(info)
Note we only use `unsafeRunSync` here to show the results. In an application, we instead use the `Memcached` instance as part of the program, like in the first example above.
@:@

Values are stored using `set`, together with an expiry. Using `get`, we get the value for a key, or `None` if the key is unset.

```scala mdoc:to-string
import scala.concurrent.duration.*

memcached.set("greeting", "Hello", 10.minutes).unsafeRunSync()

memcached.get[String]("greeting").unsafeRunSync()

memcached.get[String]("farewell").unsafeRunSync()
```

Expiry has second precision, and durations are rounded down to the nearest second. Use `Duration.Inf` for values that should not expire. Note `Duration.Zero` also means no expiry, while other durations shorter than one second result in a @:api(spies.MemcachedError).

Values are converted to and from bytes using a @:api(spies.Codec). For more details, see the page on [codecs](features/codecs.md).

There are a few more functions for working with values, listed in the following table.

| Function    | Description                                                                       |
| ----------- | --------------------------------------------------------------------------------- |
| `add`       | Sets a value, but only if the key is unset, and returns whether the value was set |
| `delete`    | Deletes the value, and returns whether there was a value                          |
| `getOrElse` | Gets the value, or a default value if the key is unset                            |
| `touch`     | Changes the expiry of a value, and returns whether there was a value              |

## Updating Values

Using `get` followed by `set` to update a value could overwrite a concurrent update. We instead use `update`, which only updates the value if it has not changed since we got the value, and otherwise tries again. Following is an example which counts to 100 using 100 parallel increment-by-one updates.

```scala mdoc:silent
import cats.syntax.all.*

val increment = memcached.update[Int]("counter", 10.seconds)(_.fold(1)(_ + 1))
val updates = List.fill(100)(increment).parSequenceVoid
val get = memcached.get[Int]("counter")
```

```scala mdoc:to-string
(updates >> get).unsafeRunSync()
```

For more details on updates, see the page on [updating](features/updating.md).
