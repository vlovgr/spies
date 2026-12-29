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

import spies.internal.Hash

/**
  * Algorithm for hashing keys, used to decide which node should have a key.
  *
  * All clients using the same nodes should also use the same algorithm.
  */
sealed abstract class HashAlgorithm {
  private[spies] def hash(key: String): Long
}

object HashAlgorithm {

  /**
    * Bits 16 to 30 of the CRC-32 checksum.
    */
  case object Crc extends HashAlgorithm {
    private[spies] override def hash(key: String): Long =
      Hash.crc(key)
  }

  /**
    * The 32-bit FNV-1 hash.
    */
  case object Fnv1_32 extends HashAlgorithm {
    private[spies] override def hash(key: String): Long =
      Hash.fnv1(key, Hash.fnvOffset32, Hash.fnvPrime32)
  }

  /**
    * The lower 32 bits of the 64-bit FNV-1 hash.
    */
  case object Fnv1_64 extends HashAlgorithm {
    private[spies] override def hash(key: String): Long =
      Hash.fnv1(key, Hash.fnvOffset64, Hash.fnvPrime64)
  }

  /**
    * The 32-bit FNV-1a hash.
    */
  case object Fnv1a_32 extends HashAlgorithm {
    private[spies] override def hash(key: String): Long =
      Hash.fnv1a(key, Hash.fnvOffset32, Hash.fnvPrime32)
  }

  /**
    * The lower 32 bits of the 64-bit FNV-1a hash.
    */
  case object Fnv1a_64 extends HashAlgorithm {
    private[spies] override def hash(key: String): Long =
      Hash.fnv1a(key, Hash.fnvOffset64, Hash.fnvPrime64)
  }

  /**
    * The first 32 bits of the SHA-384 hash.
    *
    * This is what the Amazon ElastiCache client uses for Ketama. Most
    * other clients are using MD5, and will disagree on where keys are.
    */
  case object Ketama extends HashAlgorithm {
    private[spies] override def hash(key: String): Long =
      Hash.ketama(key)
  }

  /**
    * The result of `hashCode`, as an unsigned number.
    */
  case object Native extends HashAlgorithm {
    private[spies] override def hash(key: String): Long =
      key.hashCode.toLong & 0xffffffffL
  }

  /**
    * Returns a hash algorithm from the specified function.
    *
    * When used with [[NodeLocator.Ketama]], the results should
    * be spread out between 0 and 4294967295 (32 bits).
    */
  def lift(f: String => Long): HashAlgorithm =
    new HashAlgorithm {
      private[spies] override def hash(key: String): Long =
        f(key)

      override def toString: String =
        "HashAlgorithm$" + System.identityHashCode(this)
    }
}
