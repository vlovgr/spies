# Codecs

Values are converted to and from bytes using a @:api(spies.Codec). There are codecs for `Array[Byte]`, `Boolean`, `Char`, `Double`, `Float`, `Int`, `Long`, `Short` and `String`. To store values as JSON, see the page on the [circe](../integrations/circe.md) integration.

## Defining Codecs

Use `imap` to define a codec by converting to and from a type which already has a codec.

```scala mdoc:silent
import spies.Codec

final case class UserId(value: Long)

object UserId {
  given Codec[UserId] =
    Codec[Long].imap(apply)(_.value)
}
```

If the conversion can fail, use `imapErr` and return a @:api(spies.DecodeError) for invalid values.

```scala mdoc:silent
import spies.DecodeError

enum Plan {
  case Free, Premium
}

object Plan {
  given Codec[Plan] =
    Codec[String].imapErr(name =>
      values.find(_.toString == name).toRight(DecodeError(s"unknown plan: $name"))
    )(_.toString)
}
```

Following is an example of encoding and decoding values. When getting a value which cannot be decoded, the `DecodeError` is raised as an error.

```scala mdoc:to-string
Codec[Plan].decode(Codec[Plan].encode(Plan.Premium))

Codec[Plan].decode(Codec[String].encode("Basic"))
```

For complete control over the bytes, there is `Codec.instance` which accepts an encoding and a decoding function.
