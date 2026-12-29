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

import munit.ScalaCheckSuite
import org.scalacheck.Prop.*
import scodec.bits.*

final class CodecSpec extends ScalaCheckSuite {

  /**
    * The bytes should never change, since there might be values already stored.
    */
  def assertBytes[A](
    a: A,
    bytes: ByteVector
  )(
    implicit codec: Codec[A]
  ) = {
    assertEquals(codec.encode(a), bytes)
    assertEquals(codec.decode(bytes).map(codec.encode), Right(bytes))
  }

  def assertRoundtrip[A](
    a: A
  )(
    implicit codec: Codec[A]
  ) =
    assertEquals(codec.decode(codec.encode(a)), Right(a))

  test("Boolean") {
    forAll((boolean: Boolean) => assertRoundtrip(boolean))
  }

  test("Boolean.bytes") {
    assertBytes(true, hex"01")
    assertBytes(false, hex"00")
    assertEquals(Codec[Boolean].decode(hex"02"), Right(false))
  }

  test("ByteVector") {
    forAll((bytes: Array[Byte]) => assertRoundtrip(ByteVector(bytes)))
  }

  test("ByteVector.bytes") {
    assertBytes(ByteVector(1, 2, 255), hex"0102ff")
    assertBytes(ByteVector.empty, ByteVector.empty)
  }

  test("Char") {
    forAll((char: Char) => assertRoundtrip(char))
  }

  test("Char.bytes") {
    assertBytes('a', hex"0061")
    assertBytes('€', hex"20ac")
    assertBytes('\uffff', hex"ffff")
  }

  test("Double") {
    forAll((double: Double) => assertRoundtrip(double))
  }

  test("Double.bytes") {
    assertBytes(1.5d, hex"3ff8000000000000")
    assertBytes(-0.0d, hex"8000000000000000")
    assertBytes(Double.NaN, hex"7ff8000000000000")
    assertBytes(Double.MinValue, hex"ffefffffffffffff")
  }

  test("Float") {
    forAll((float: Float) => assertRoundtrip(float))
  }

  test("Float.bytes") {
    assertBytes(1.5f, hex"3fc00000")
    assertBytes(-0.0f, hex"80000000")
    assertBytes(Float.NaN, hex"7fc00000")
    assertBytes(Float.MinValue, hex"ff7fffff")
  }

  test("Int") {
    forAll((int: Int) => assertRoundtrip(int))
  }

  test("Int.bytes") {
    assertBytes(1, hex"00000001")
    assertBytes(-2, hex"fffffffe")
    assertBytes(0x01020304, hex"01020304")
    assertBytes(Int.MinValue, hex"80000000")
  }

  test("Int.length") {
    assertEquals(Codec[Int].decode(hex"000001"), Left(DecodeError("unexpected length 3, expected 4")))
    assertEquals(Codec[Int].decode(hex"0000000001"), Left(DecodeError("unexpected length 5, expected 4")))
  }

  test("Long") {
    forAll((long: Long) => assertRoundtrip(long))
  }

  test("Long.bytes") {
    assertBytes(1L, hex"0000000000000001")
    assertBytes(-2L, hex"fffffffffffffffe")
    assertBytes(0x0102030405060708L, hex"0102030405060708")
    assertBytes(Long.MinValue, hex"8000000000000000")
  }

  test("Short") {
    forAll((short: Short) => assertRoundtrip(short))
  }

  test("Short.bytes") {
    assertBytes[Short](1, hex"0001")
    assertBytes[Short](-2, hex"fffe")
    assertBytes[Short](258, hex"0102")
    assertBytes[Short](Short.MinValue, hex"8000")
  }

  test("String") {
    forAll((string: String) => assertRoundtrip(string))
  }

  test("String.bytes") {
    assertBytes("", ByteVector.empty)
    assertBytes("key", hex"6b6579")
    assertBytes("héllo € 😀", hex"68c3a96c6c6f20e282ac20f09f9880")
  }

  test("String.invalid") {
    assertEquals(Codec[String].encode("\ud83d"), hex"3f")
    assertEquals(Codec[String].decode(hex"ff61"), Right("\ufffda"))
  }

  test("imap") {
    val codec = Codec[Int].imap(_.toString)(_.toInt)
    assertEquals(codec.encode("1"), hex"00000001")
    assertEquals(codec.decode(hex"00000001"), Right("1"))
  }

  test("imapErr") {
    val codec = Codec[Int].imapErr(n => if (n > 0) Right(n) else Left(DecodeError("not positive")))(identity)
    assertEquals(codec.decode(hex"00000001"), Right(1))
    assertEquals(codec.decode(hex"00000000"), Left(DecodeError("not positive")))
  }
}
