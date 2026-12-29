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
import fs2.hashing.HashAlgorithm
import fs2.hashing.Hashing
import java.nio.charset.StandardCharsets
import scodec.bits.BitVector
import scodec.bits.crc.crc32

/**
  * Hash functions with the same results as the Amazon ElastiCache client.
  */
private[spies] object Hash {
  val fnvOffset32: Long = 2166136261L
  val fnvOffset64: Long = 0xcbf29ce484222325L

  val fnvPrime32: Long = 16777619L
  val fnvPrime64: Long = 0x100000001b3L

  def crc(key: String): Long =
    (crc32(BitVector.view(key.getBytes(StandardCharsets.UTF_8))).toInt() >> 16 & 0x7fff).toLong

  def fnv1(
    key: String,
    offset: Long,
    prime: Long
  ): Long = {
    var hash = offset
    var i = 0
    while (i < key.length) {
      hash = (hash * prime) ^ key.charAt(i).toLong
      i += 1
    }
    hash & 0xffffffffL
  }

  def fnv1a(
    key: String,
    offset: Long,
    prime: Long
  ): Long = {
    var hash = offset
    var i = 0
    while (i < key.length) {
      hash = (hash ^ key.charAt(i).toLong) * prime
      i += 1
    }
    hash & 0xffffffffL
  }

  def ketama(key: String): Long =
    unsignedInt(sha384(key), 0)

  /**
    * Returns four hashes, which are used as the positions of a node.
    */
  def ketamaPositions(key: String): List[Long] = {
    val bytes = sha384(key)
    List(0, 4, 8, 12).map(unsignedInt(bytes, _))
  }

  private def sha384(key: String): Chunk[Byte] =
    Hashing.hashChunk(sha384Algorithm, Chunk.array(key.getBytes(StandardCharsets.UTF_8))).bytes

  // With Scala Native, FS2 uses the name `SHA-384`, which OpenSSL 3.0 doesn't always recognize
  private val sha384Algorithm: HashAlgorithm =
    if (System.getProperty("java.vm.name") == "Scala Native") HashAlgorithm.Named("SHA384")
    else HashAlgorithm.SHA384

  private def unsignedInt(bytes: Chunk[Byte], index: Int): Long =
    (bytes(index + 3) & 0xffL) << 24 |
      (bytes(index + 2) & 0xffL) << 16 |
      (bytes(index + 1) & 0xffL) << 8 |
      (bytes(index) & 0xffL)
}
