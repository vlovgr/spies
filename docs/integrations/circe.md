# circe

The `spies-circe` module provides a @:api(spies.Codec) for storing values as JSON using [circe](https://circe.github.io/circe).

## Getting Started

To get started with [sbt](https://scala-sbt.org), add the following line to your `build.sbt` file.

```scala
libraryDependencies += "@ORGANIZATION@" %% "spies-circe" % "@VERSION@"
```

## Codecs

Use `spies.circe.circeCodec` to create a `Codec` for any type with a circe `Decoder` and `Encoder`.

```scala mdoc:silent
import io.circe.Decoder
import io.circe.Encoder
import spies.Codec

final case class User(id: Long, name: String)

object User {
  given Decoder[User] =
    Decoder.forProduct2("id", "name")(apply)

  given Encoder[User] =
    Encoder.forProduct2("id", "name")(user => (user.id, user.name))

  given Codec[User] =
    spies.circe.circeCodec
}
```

Following is an example of the bytes stored for a value, shown as a `String`.

```scala mdoc:to-string
new String(Codec[User].encode(User(1, "Alice")), "UTF-8")
```
