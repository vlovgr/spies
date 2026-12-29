/*
 * Copyright 2025 Magine Pro
 * Copyright 2026 Viktor Rudebeck
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package spies

import cats.effect.IO
import cats.syntax.all.*
import munit.CatsEffectSuite
import munit.ScalaCheckEffectSuite
import org.scalacheck.Arbitrary.arbitrary
import org.scalacheck.Gen
import org.scalacheck.effect.PropF
import scodec.bits.ByteVector
import spies.Transcoder.Encoded

/**
  * The expected flags and sizes are from version 1.2.5 of the Amazon ElastiCache client.
  */
final class TranscoderSpec extends CatsEffectSuite with ScalaCheckEffectSuite {
  val compressible: ByteVector =
    ByteVector.view(Array.tabulate(20000)(n => (n % 251).toByte))

  val incompressible: ByteVector =
    ByteVector.view(new scala.util.Random(0L).nextBytes(20000))

  val default: Transcoder[IO] =
    Transcoder.default[IO]

  test("default.decode") {
    // Compressed by the Amazon ElastiCache client
    val compressed =
      ByteVector.fromValidBase64(
        "H4sIAAAAAAAA/+3P1yIQAABAURQtRIpK2Tu7oU1SqRCS7BAa2iVZFdo0aBDaGVGRVLaWEYq21RSiRNme+g0P9/zBERAUGjZc" +
          "WGTEyFGjx4iKiY+VkBwnNX6CtMzESZNlp0yVk1dQVFJWUVVT19DUmqato6unb2A4fcbMWUaz58ydN3/BQmOTRaaLzZYsXWa+" +
          "fMVKC0urVdY2tqvt1tivdXB0cnZxdVvn7uG53svbZ8PGTZt9t2zdtn3Hzl279/jt9d8XEBgUHLL/wMHQsPBDh48cPXb8RETk" +
          "yVOnz0RFnz13/kJM7MW4+IRLl69cvXb9xs3EpOSUW6lpt+/cTc+4l3k/68HDR9k5uXn5BYVFj588ffa8uKS07EV5ReXLV1XV" +
          "r9+8fff+w8ea2rr6hk+fv3z99r3xR1Nzy8/Wtl+/2/90dP7919Xd09vXPzAoQJ06derUqVOnTp06derUqVOnTp06derUqVOn" +
          "Tp06derUqVOnTp06derUqVOnTp06derUqVOnTp06derUqVOnTp06derUqVOnTp06derUqVOnTp06depDqf4f58YfNiBOAAA="
      )

    default.decode(2050, compressed).assertEquals(compressible) >>
      default.decode(2048, compressible).assertEquals(compressible)
  }

  test("default.decode.invalid") {
    default.encode(compressible).flatMap { case Encoded(flags, bytes) =>
      List(ByteVector.empty, ByteVector(1, 2, 3), incompressible, bytes.dropRight(10), bytes.dropRight(100))
        .map(default.decode(flags, _).intercept[DecodeError].void)
        .sequence_
    }
  }

  test("default.decode.unexpectedFlags") {
    List(0, 1, 2, 256, 2049, 4096).traverse_ { flags =>
      default
        .decode(flags, ByteVector.empty)
        .interceptMessage[DecodeError](s"unexpected flags $flags")
    }
  }

  test("default.encode") {
    val atThreshold = ByteVector.fill(16384)(0)
    val aboveThreshold = ByteVector.fill(16385)(0)

    default.encode(ByteVector.empty).assertEquals(Encoded(2048, ByteVector.empty)) >>
      default.encode(atThreshold).assertEquals(Encoded(2048, atThreshold)) >>
      default.encode(incompressible).assertEquals(Encoded(2048, incompressible)) >>
      default.encode(aboveThreshold).map { case Encoded(flags, bytes) =>
        assertEquals(flags, 2050)
        assert(bytes.size < 100, bytes.size)
      }
  }

  test("default.roundtrip") {
    val gen =
      for {
        size <- Gen.chooseNum(0, 100000)
        seed <- arbitrary[Long]
        values <- Gen.oneOf(1, 10, 256)
        random = new scala.util.Random(seed)
      } yield ByteVector.view(Array.fill(size)(random.nextInt(values).toByte))

    PropF.forAllNoShrinkF(gen) { bytes =>
      default
        .encode(bytes)
        .flatMap(encoded => default.decode(encoded.flags, encoded.bytes))
        .assertEquals(bytes)
    }
  }

  test("gzip.threshold") {
    val transcoder = Transcoder.gzip[IO](threshold = 99)

    transcoder.encode(ByteVector.fill(99)(0)).map(_.flags).assertEquals(2048) >>
      transcoder.encode(ByteVector.fill(100)(0)).map(_.flags).assertEquals(2050)
  }

  test("raw") {
    val raw = Transcoder.raw[IO]

    raw.encode(compressible).assertEquals(Encoded(2048, compressible)) >>
      raw.decode(1234, compressible).assertEquals(compressible)
  }
}
