# Updating

Values are updated using check-and-set (CAS), which only updates a value if it has not changed since we got the value. If the value has changed, the update is [retried](#retries) using the new value.

```scala mdoc:silent
import cats.effect.IO
import scala.concurrent.duration.*
import spies.Memcached

def increment(memcached: Memcached[IO]): IO[Unit] =
  memcached.update[Int]("counter", 10.seconds)(_.fold(1)(_ + 1))
```

The function receives the current value, or `None` if the key is unset, and can be invoked several times due to retries.

There are several functions for updating values, listed in the following table.

| Function       | Description                                                                   |
| -------------- | ----------------------------------------------------------------------------- |
| `update`       | Updates the value                                                             |
| `updateAndGet` | Updates the value, and returns the updated value                              |
| `updateOption` | Updates the value, but only if the function returns `Some`                    |
| `getAndSet`    | Sets a new value, and returns the previous value                              |
| `getAndUpdate` | Updates the value, and returns the previous value                             |
| `modify`       | Updates the value, and returns a result from the function                     |
| `modifyOption` | Like `modify`, but only updates the value if the function returns a new value |

The expiry can also depend on the value, by using `updateOption` or `modifyOption` without specifying an expiry. The function then returns the expiry together with the value.

## Retries

Retries are decided by a @:api(spies.CasRetryPolicy). The default policy uses exponential backoff with jitter, where delays are at most 250 milliseconds, and retries up to 10 times. When there are no more retries, a @:api(spies.MemcachedError) is raised.

A different policy can be specified when connecting. Following is an example with longer delays and more retries.

```scala mdoc:silent
import cats.effect.Resource
import cats.effect.std.Random
import spies.CasRetryPolicy

val memcached: Resource[IO, Memcached[IO]] =
  Random.scalaUtilRandom[IO].toResource.flatMap { random =>
    given Random[IO] = random

    Memcached.localhost[IO](
      CasRetryPolicy.exponentialBackoff[IO](
        baseDelay = 10.millis,
        maxDelay = 1.second,
        maxRetries = 20
      )
    )
  }
```

There is also `CasRetryPolicy.fixed` for a fixed delay without limiting retries, `CasRetryPolicy.never` for no retries, and `CasRetryPolicy.lift` for creating a policy from a function.

## Single Attempts

To attempt an update without retries, use `tryUpdate`, which returns whether the value was updated. Similarly, `tryModify` returns the result from the function, or `None` if the value was not updated.

If the new value depends on an effect, use `access` to get the current value, together with a function for updating the value. The function returns `false` if the value has changed since it was accessed, in which case the value is not updated.

```scala mdoc:silent
def refresh(memcached: Memcached[IO], load: IO[String]): IO[Boolean] =
  memcached.access[String]("key").flatMap { case (_, update) =>
    load.flatMap(value => update(value, 10.minutes))
  }
```
