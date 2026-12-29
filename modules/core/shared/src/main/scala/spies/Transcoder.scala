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

import cats.effect.kernel.Async
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import fs2.compression.DeflateParams
import fs2.compression.InflateParams
import fs2.compression.ZLibParams.Header
import fs2.io.compression.fs2ioCompressionForAsync
import scala.util.control.NonFatal
import scodec.bits.ByteVector
import spies.Transcoder.Encoded

/**
  * Determines how the bytes from a [[Codec]] are stored.
  *
  * Memcached stores a number, called flags, along with every value. The
  * flags are used to know how to get back the original bytes.
  */
trait Transcoder[F[_]] {

  /**
    * Returns the original bytes, given what was stored.
    */
  def decode(flags: Int, bytes: ByteVector): F[ByteVector]

  /**
    * Returns what should be stored for the specified bytes.
    */
  def encode(bytes: ByteVector): F[Encoded]
}

object Transcoder {
  final case class Encoded(flags: Int, bytes: ByteVector)

  /**
    * Returns the default transcoder, which uses [[Transcoder.gzip]]
    * for values larger than 16384 bytes.
    */
  def default[F[_]: Async]: Transcoder[F] =
    gzip(threshold = 16384)

  /**
    * Returns a transcoder which compresses values larger than the
    * specified number of bytes, but only if they become smaller.
    *
    * The flags are the same as for byte arrays in the Spymemcached and
    * Amazon ElastiCache clients. Decoding results in a [[DecodeError]]
    * for all other flags.
    */
  def gzip[F[_]](
    threshold: Int
  )(
    implicit F: Async[F]
  ): Transcoder[F] =
    new Transcoder[F] {
      private val compression = fs2ioCompressionForAsync[F]

      override def decode(flags: Int, bytes: ByteVector): F[ByteVector] =
        if (flags == bytesFlag)
          F.pure(bytes)
        else if (flags == (bytesFlag | gzipFlag))
          Stream
            .chunk(Chunk.byteVector(bytes))
            .covary[F]
            .through(compression.gunzip(InflateParams(bufferSize, Header.GZIP)))
            .flatMap(_.content)
            .compile
            .to(ByteVector)
            .map(_.compact)
            .adaptError { case NonFatal(e) => DecodeError(s"unable to decompress: ${e.getMessage}") }
        else F.raiseError(DecodeError(s"unexpected flags $flags"))

      override def encode(bytes: ByteVector): F[Encoded] =
        if (bytes.length > threshold)
          Stream
            .chunk(Chunk.byteVector(bytes))
            .covary[F]
            .through(compression.gzip(None, None, None, DeflateParams(bufferSize, Header.GZIP)))
            .compile
            .to(ByteVector)
            .map { compressed =>
              if (compressed.length < bytes.length)
                Encoded(bytesFlag | gzipFlag, compressed)
              else Encoded(bytesFlag, bytes)
            }
        else F.pure(Encoded(bytesFlag, bytes))
    }

  /**
    * Returns a transcoder which stores bytes as they are.
    *
    * The flags are ignored when decoding, so it can be used
    * for values which have been stored by any other client.
    */
  def raw[F[_]](
    implicit F: Async[F]
  ): Transcoder[F] =
    new Transcoder[F] {
      override def decode(flags: Int, bytes: ByteVector): F[ByteVector] =
        F.pure(bytes)

      override def encode(bytes: ByteVector): F[Encoded] =
        F.pure(Encoded(bytesFlag, bytes))
    }

  private val bufferSize: Int = 32 * 1024

  private val bytesFlag: Int = 2048

  private val gzipFlag: Int = 2
}
