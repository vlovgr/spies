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

import cats.Invariant
import java.nio.charset.StandardCharsets
import scodec.bits.ByteVector

sealed abstract class Codec[A] {
  def encode(value: A): ByteVector

  def decode(bytes: ByteVector): Either[DecodeError, A]

  final def imap[B](f: A => B)(g: B => A): Codec[B] =
    Codec.instance(
      b => encode(g(b)),
      bytes => decode(bytes).map(f)
    )

  final def imapErr[B](f: A => Either[DecodeError, B])(g: B => A): Codec[B] =
    Codec.instance(
      b => encode(g(b)),
      bytes => decode(bytes).flatMap(f)
    )
}

object Codec {
  def apply[A](
    implicit codec: Codec[A]
  ): Codec[A] =
    codec

  def instance[A](
    encode: A => ByteVector,
    decode: ByteVector => Either[DecodeError, A]
  ): Codec[A] = {
    val _encode = encode
    val _decode = decode
    new Codec[A] {
      override def encode(value: A): ByteVector =
        _encode(value)

      override def decode(bytes: ByteVector): Either[DecodeError, A] =
        _decode(bytes)

      override def toString: String =
        "Codec$" + System.identityHashCode(this)
    }
  }

  private def fixedLength[A](
    length: Int,
    encode: A => Array[Byte],
    decode: Array[Byte] => A
  ): Codec[A] =
    Codec.instance(
      value => ByteVector.view(encode(value)),
      bytes =>
        if (bytes.length == length.toLong)
          Right(decode(bytes.toArrayUnsafe))
        else Left(DecodeError(s"unexpected length ${bytes.length}, expected $length"))
    )

  implicit val codecBoolean: Codec[Boolean] =
    fixedLength(
      1,
      value => Array(if (value) 1.asInstanceOf[Byte] else 0.asInstanceOf[Byte]),
      bytes => bytes(0) == 1.asInstanceOf[Byte]
    )

  implicit val codecByteVector: Codec[ByteVector] =
    Codec.instance(bytes => bytes, bytes => Right(bytes))

  implicit val codecChar: Codec[Char] =
    fixedLength(
      2,
      value =>
        Array(
          (value >>> 8).asInstanceOf[Byte],
          value.asInstanceOf[Byte]
        ),
      bytes =>
        ((bytes(0).asInstanceOf[Int] & 255) << 8 |
          bytes(1).asInstanceOf[Int] & 255)
          .asInstanceOf[Char]
    )

  implicit val codecInt: Codec[Int] =
    fixedLength(
      4,
      value =>
        Array(
          (value >>> 24).asInstanceOf[Byte],
          (value >>> 16).asInstanceOf[Byte],
          (value >>> 8).asInstanceOf[Byte],
          value.asInstanceOf[Byte]
        ),
      bytes =>
        (bytes(0).asInstanceOf[Int] & 255) << 24 |
          (bytes(1).asInstanceOf[Int] & 255) << 16 |
          (bytes(2).asInstanceOf[Int] & 255) << 8 |
          bytes(3).asInstanceOf[Int] & 255
    )

  implicit val codecLong: Codec[Long] =
    fixedLength(
      8,
      value =>
        Array(
          (value >>> 56).asInstanceOf[Byte],
          (value >>> 48).asInstanceOf[Byte],
          (value >>> 40).asInstanceOf[Byte],
          (value >>> 32).asInstanceOf[Byte],
          (value >>> 24).asInstanceOf[Byte],
          (value >>> 16).asInstanceOf[Byte],
          (value >>> 8).asInstanceOf[Byte],
          value.asInstanceOf[Byte]
        ),
      bytes =>
        (bytes(0).asInstanceOf[Long] & 255) << 56 |
          (bytes(1).asInstanceOf[Long] & 255) << 48 |
          (bytes(2).asInstanceOf[Long] & 255) << 40 |
          (bytes(3).asInstanceOf[Long] & 255) << 32 |
          (bytes(4).asInstanceOf[Long] & 255) << 24 |
          (bytes(5).asInstanceOf[Long] & 255) << 16 |
          (bytes(6).asInstanceOf[Long] & 255) << 8 |
          bytes(7).asInstanceOf[Long] & 255
    )

  implicit val codecDouble: Codec[Double] =
    Codec.instance(
      value => codecLong.encode(java.lang.Double.doubleToLongBits(value)),
      bytes => codecLong.decode(bytes).map(java.lang.Double.longBitsToDouble)
    )

  implicit val codecFloat: Codec[Float] =
    Codec.instance(
      value => codecInt.encode(java.lang.Float.floatToIntBits(value)),
      bytes => codecInt.decode(bytes).map(java.lang.Float.intBitsToFloat)
    )

  implicit val codecInvariant: Invariant[Codec] =
    new Invariant[Codec] {
      override def imap[A, B](codec: Codec[A])(f: A => B)(g: B => A): Codec[B] =
        codec.imap(f)(g)
    }

  implicit val codecShort: Codec[Short] =
    fixedLength(
      2,
      value =>
        Array(
          (value >>> 8).asInstanceOf[Byte],
          value.asInstanceOf[Byte]
        ),
      bytes =>
        ((bytes(0).asInstanceOf[Short] & 255) << 8 |
          bytes(1).asInstanceOf[Short] & 255)
          .asInstanceOf[Short]
    )

  /**
    * Codec for strings, using UTF-8.
    *
    * Bytes which are not valid UTF-8 are replaced when decoding,
    * while `ByteVector.decodeUtf8` would result in an error.
    */
  implicit val codecString: Codec[String] =
    Codec.instance(
      value => ByteVector.view(value.getBytes(StandardCharsets.UTF_8)),
      bytes => Right(new String(bytes.toArrayUnsafe, StandardCharsets.UTF_8))
    )
}
