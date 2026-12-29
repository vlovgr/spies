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

package spies.internal

import fs2.Chunk
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.*
import scala.annotation.tailrec
import scala.collection.mutable.ListBuffer
import scodec.bits.ByteVector
import spies.internal.Ascii.Reply
import spies.internal.Ascii.Request

final class AsciiSpec extends ScalaCheckSuite {
  def ascii(string: String): Array[Byte] =
    string.getBytes("US-ASCII")

  def ascii(bytes: ByteVector): String =
    new String(bytes.toArray, "US-ASCII")

  def bytes(string: String): ByteVector =
    ByteVector.view(ascii(string))

  /**
    * Encodes all requests, and returns the bytes to be sent in each write.
    */
  def encode(requests: List[Request], maxBytes: Int): List[ByteVector] = {
    val encoder = new Ascii.Encoder(maxBytes)

    // The bytes have to be copied, since the encoder reuses the array
    def result(): ByteVector =
      ByteVector(encoder.result().toArray)

    @tailrec
    def loop(remaining: List[Request], writes: List[ByteVector]): List[ByteVector] =
      remaining match {
        case request :: rest if encoder.add(request) => loop(rest, writes)
        case Nil => (result() :: writes).reverse
        case remaining => loop(remaining, result() :: writes)
      }

    loop(requests, Nil)
  }

  def encodeString(requests: Request*): String =
    encode(requests.toList, maxBytes = 65536).map(ascii).mkString

  /**
    * Decodes all replies, where the bytes arrive in pieces of the specified sizes.
    */
  def decode(
    replies: ByteVector,
    sizes: Iterator[Int],
    maxValueSize: Int = 1000000,
    maxCopySize: Int = 65536
  ): List[String] = {
    val decoder = new Ascii.Decoder(maxValueSize, maxCopySize)
    val decoded = ListBuffer.empty[String]
    var remaining = replies

    while (remaining.nonEmpty) {
      val (received, rest) = remaining.splitAt(sizes.next().toLong)
      decoder.append(Chunk.array(received.toArray))
      remaining = rest

      var reply = decoder.next()
      while (reply != Reply.Incomplete) {
        decoded += show(reply)
        reply = if (reply == Reply.Unexpected) Reply.Incomplete else decoder.next()
      }
    }

    decoded.toList
  }

  def decode(replies: String): List[String] =
    decode(bytes(replies), Iterator.continually(65536))

  def show(reply: Reply): String =
    reply match {
      case Reply.Value(key, flags, casId, bytes) =>
        s"Value(${new String(key, "US-ASCII")}, $flags, $casId, ${ascii(bytes)})"
      case Reply.TooLarge(key, size) =>
        s"TooLarge(${new String(key, "US-ASCII")}, $size)"
      case reply => reply.toString
    }

  test("add") {
    assertEquals(
      encodeString(Ascii.add(ascii("key"), 2048, 60, bytes("value"))),
      "add key 2048 60 5\r\nvalue\r\n"
    )
  }

  test("auth") {
    assertEquals(
      encodeString(Ascii.auth("username", "password")),
      "set auth 0 0 17\r\nusername password\r\n"
    )
  }

  test("cas") {
    assertEquals(
      encodeString(Ascii.cas(ascii("key"), 2048, 60, bytes("value"), 123L)),
      "cas key 2048 60 5 123\r\nvalue\r\n"
    )

    // The number is unsigned in memcached
    assertEquals(
      encodeString(Ascii.cas(ascii("key"), 0, 0, ByteVector.empty, -1L)),
      "cas key 0 0 0 18446744073709551615\r\n\r\n"
    )
  }

  test("delete") {
    assertEquals(encodeString(Ascii.delete(ascii("key"))), "delete key\r\n")
  }

  test("encodeKey") {
    def isValid(key: String): Boolean =
      Ascii.encodeKey(key).isRight

    assertEquals(Ascii.encodeKey("key").map(_.toList), Right(ascii("key").toList))
    assert(isValid("a" * 250))
    assert(isValid("é" * 125))
    assert(isValid("key\t"))
    assert(!isValid(""))
    assert(!isValid("a" * 251))
    assert(!isValid("é" * 126))
    assert(!isValid("key with spaces"))
    assert(!isValid("key\r\nflush_all\r\n"))
    assert(!isValid("key\r"))
    assert(!isValid("key\n"))
    assert(!isValid("key\u0000"))
  }

  test("get") {
    assertEquals(encodeString(Ascii.get(ascii("key"))), "get key\r\n")
  }

  test("get.merged") {
    val gets = List("a", "b", "c").map(key => Ascii.get(ascii(key)))
    val delete = Ascii.delete(ascii("d"))
    val others = List("e", "f").map(key => Ascii.gets(ascii(key)))

    assertEquals(
      encodeString((gets ++ List(delete) ++ others)*),
      "get a b c\r\ndelete d\r\ngets e f\r\n"
    )

    assertEquals(
      (gets ++ others).collect { case get: Request.Get => get.isLast },
      List(false, false, true, false, true)
    )
  }

  test("get.merged.maxLength") {
    val key = "k" * 250
    val gets = List.fill(20)(Ascii.get(ascii(key)))
    val lines = encodeString(gets*).linesWithSeparators.toList

    assertEquals(lines.map(_.count(_ == ' ')), List(8, 8, 4))
    assert(lines.forall(_.length <= 2048))
  }

  test("getConfiguration") {
    assertEquals(encodeString(Ascii.getConfiguration), "config get cluster\r\n")
  }

  test("set") {
    assertEquals(
      encodeString(Ascii.set(ascii("key"), 2050, 0, ByteVector.empty)),
      "set key 2050 0 0\r\n\r\n"
    )

    // The number is unsigned in memcached
    assertEquals(
      encodeString(Ascii.set(ascii("key"), -1, Int.MaxValue, bytes("value"))),
      "set key 4294967295 2147483647 5\r\nvalue\r\n"
    )
  }

  test("set.large") {
    List(8191, 8192, 8193, 100000).foreach { size =>
      val value = "v" * size
      assertEquals(
        encodeString(Ascii.set(ascii("key"), 0, 0, bytes(value))),
        s"set key 0 0 $size\r\n$value\r\n"
      )
    }
  }

  test("touch") {
    assertEquals(encodeString(Ascii.touch(ascii("key"), 60)), "touch key 60\r\n")
  }

  val requestGen: Gen[Request] =
    for {
      key <- Gen.chooseNum(1, 250).map("k" * _).map(ascii)
      size <- Gen.oneOf(Gen.chooseNum(0, 1000), Gen.chooseNum(1000, 60000))
      request <- Gen.oneOf(
        Ascii.delete(key),
        Ascii.get(key),
        Ascii.gets(key),
        Ascii.set(key, 0, 0, ByteVector.fill(size.toLong)('v'))
      )
    } yield request

  test("encoder.maxBytes") {
    forAll(Gen.listOf(requestGen), Gen.oneOf(300, 5000, 65536)) { (requests, maxBytes) =>
      // Merging depends on which requests are in the same write, but nothing else does
      def withoutMerging(writes: List[ByteVector]): String =
        writes.map(ascii).mkString.replaceAll("\r\n(gets?) ", " ").replaceAll("(gets?) ", "")

      val writes = encode(requests, maxBytes)
      assert(writes.forall(_.size <= maxBytes))
      assertEquals(withoutMerging(writes), withoutMerging(encode(requests, 8 * 1024 * 1024)))
    }
  }

  test("decoder.errors") {
    assertEquals(
      decode("ERROR\r\nCLIENT_ERROR bad data chunk\r\nSERVER_ERROR out of memory storing object\r\n"),
      List(
        "Error(ERROR)",
        "Error(CLIENT_ERROR bad data chunk)",
        "Error(SERVER_ERROR out of memory storing object)"
      )
    )
  }

  test("decoder.replies") {
    assertEquals(
      decode("DELETED\r\nEND\r\nEXISTS\r\nNOT_FOUND\r\nNOT_STORED\r\nSTORED\r\nTOUCHED\r\n"),
      List("Deleted", "End", "Exists", "NotFound", "NotStored", "Stored", "Touched")
    )
  }

  test("decoder.split") {
    val tooLarge = "1234567890\r\nEND\r\n1234567890123"
    val replies =
      bytes {
        "STORED\r\nVALUE a 0 0\r\n\r\nVALUE bb 2048 5 123\r\nSTORE\r\nEND\r\n" +
          "CONFIG cluster 0 11\r\n1\nhost||80\n\r\nEND\r\nSERVER_ERROR busy\r\n" +
          s"VALUE c 4294967295 30 18446744073709551615\r\n$tooLarge\r\nEND\r\n" +
          "VALUE d 1 20\r\n12345678901234567890\r\nTOUCHED\r\n"
      }

    val expected =
      List(
        "Stored",
        "Value(a, 0, 0, )",
        "Value(bb, 2048, 123, STORE)",
        "End",
        "Value(cluster, 0, 0, 1\nhost||80\n)",
        "End",
        "Error(SERVER_ERROR busy)",
        "TooLarge(c, 30)",
        "End",
        "Value(d, 1, 0, 12345678901234567890)",
        "Touched"
      )

    // Checks both small values, which are copied, and larger values
    List(1000, 10).foreach { maxCopySize =>
      def assertSplit(sizes: Iterator[Int]) =
        assertEquals(decode(replies, sizes, maxValueSize = 29, maxCopySize), expected)

      (1 to replies.size.toInt).foreach { size =>
        assertSplit(Iterator.continually(size))
        assertSplit(Iterator(size) ++ Iterator.continually(1000))
      }
    }
  }

  test("decoder.unexpected") {
    List(
      "\r\n",
      "HELLO\r\n",
      "STORED \r\n",
      "STORED\n",
      "stored\r\n",
      "VALUE\r\n",
      "VALUE key\r\n",
      "VALUE key 0\r\n",
      "VALUE key 0 \r\n",
      "VALUE key 0 x\r\n",
      "VALUE key 0 -1\r\n",
      "VALUE key 0 1 2 3\r\nx\r\n",
      "VALUE key 0 1\r\nxyz\r\n",
      "a" * 3000
    ).foreach(reply => assertEquals(decode(reply), List("Unexpected"), clue(reply)))
  }

  test("decoder.missing") {
    val decoder = new Ascii.Decoder(maxValueSize = 1000, maxCopySize = 10)
    assertEquals(decoder.missing, 0L)

    decoder.append(Chunk.array(ascii("VALUE key 0 100\r\n" + "v" * 30)))
    assertEquals(decoder.next(), Reply.Incomplete)
    assertEquals(decoder.missing, 72L)

    decoder.append(Chunk.array(ascii("v" * 70 + "\r")))
    assertEquals(decoder.next(), Reply.Incomplete)
    assertEquals(decoder.missing, 1L)

    decoder.append(Chunk.array(ascii("\n")))
    assertEquals(show(decoder.next()), s"Value(key, 0, 0, ${"v" * 100})")
    assertEquals(decoder.missing, 0L)
  }

  /**
    * Values shouldn't keep much more in memory than what they need.
    */
  test("decoder.copies") {
    def valueSize(size: Int, maxCopySize: Int): Int = {
      val decoder = new Ascii.Decoder(maxValueSize = 100000, maxCopySize)
      decoder.append(Chunk.array(ascii(s"VALUE key 0 $size\r\n${"v" * size}\r\n" + "x" * 60000)))
      decoder.next() match {
        case value: Reply.Value => value.bytes.toArrayUnsafe.length
        case reply => fail(s"unexpected $reply")
      }
    }

    assertEquals(valueSize(size = 100, maxCopySize = 65536), 100)
    assertEquals(valueSize(size = 100, maxCopySize = 10), 100)
  }
}
