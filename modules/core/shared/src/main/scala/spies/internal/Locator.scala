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

import com.comcast.ip4s.Host
import com.comcast.ip4s.IDN
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Ipv6Address
import com.comcast.ip4s.SocketAddress
import scala.collection.mutable
import spies.HashAlgorithm
import spies.KetamaKeyFormat

/**
  * Finds the index of the node to use for a key.
  */
private[spies] sealed abstract class Locator {

  /**
    * Returns the node which should have keys with the specified hash.
    */
  def primary(hash: Long): Int

  /**
    * Returns the nodes to try, in order, when the primary one can't be used.
    */
  def fallbacks(key: String, hash: Long): Iterator[Int]
}

private[spies] object Locator {
  def arrayModulo(size: Int): Locator =
    new Locator {
      override def primary(hash: Long): Int =
        Math.floorMod(hash, size.toLong).toInt

      override def fallbacks(key: String, hash: Long): Iterator[Int] =
        Iterator.range(1, size).map(offset => (primary(hash) + offset) % size)
    }

  /**
    * Returns a locator where every node has several positions on a ring,
    * and keys belong to the node with the next position after the hash.
    *
    * @param names the name of each node, which decides the positions
    * @param weights the weight of each node, or empty to not use weights
    */
  def ketama(
    names: Vector[String],
    weights: Vector[Int],
    hashAlgorithm: HashAlgorithm
  ): Locator = {
    val ring = mutable.TreeMap.empty[Long, Int]

    names.zipWithIndex.foreach { case (name, node) =>
      val positions =
        if (weights.nonEmpty) {
          val share = weights(node).toFloat / weights.sum.toFloat
          val count = (share * 160f / 4 * names.size.toFloat + 0.0000000001).toFloat.toInt
          Vector.tabulate(count)(n => Hash.ketamaPositions(s"$name-$n")).flatten
        } else if (hashAlgorithm == HashAlgorithm.Ketama)
          Vector.tabulate(40)(n => Hash.ketamaPositions(s"$name-$n")).flatten
        else Vector.tabulate(160)(n => hashAlgorithm.hash(s"$name-$n"))

      positions.foreach(ring.update(_, node))
    }

    val positions = ring.keysIterator.toArray
    val nodes = ring.valuesIterator.toArray

    new Locator {
      override def primary(hash: Long): Int = {
        val index = java.util.Arrays.binarySearch(positions, hash)
        val next = if (index < 0) -index - 1 else index
        nodes(if (next < nodes.length) next else 0)
      }

      override def fallbacks(key: String, hash: Long): Iterator[Int] =
        Iterator
          .range(0, 6)
          .scanLeft(hash) { (previous, attempt) =>
            val next = hashAlgorithm.hash(s"$attempt$key")
            (previous + (next ^ (next >>> 32)).toInt) & 0xffffffffL
          }
          .map(primary)
    }
  }

  /**
    * Returns the name deciding the positions of a node on a Ketama ring.
    *
    * @param ip the IP address of the node, if it's known
    */
  def ketamaName(
    keyFormat: KetamaKeyFormat,
    address: SocketAddress[Host],
    ip: Option[IpAddress]
  ): String = {
    val host =
      address.host match {
        case idn: IDN => idn.hostname.toString
        case host => host.toString
      }

    keyFormat match {
      case KetamaKeyFormat.Libmemcached if address.port.value == 11211 =>
        host
      case KetamaKeyFormat.Libmemcached =>
        s"$host:${address.port}"
      case KetamaKeyFormat.Spymemcached =>
        ip.map(_.collapseMappedV4.fold(_.toString, uncompressed(_))) match {
          case Some(ip) => s"$ip:${address.port}"
          case None => s"$host/<unresolved>:${address.port}"
        }
    }
  }

  /**
    * Returns the address like Java does, which is without `::` for zeros.
    */
  private def uncompressed(ip: Ipv6Address): String =
    ip.toBytes
      .grouped(2)
      .map(bytes => Integer.toHexString((bytes(0) & 0xff) << 8 | (bytes(1) & 0xff)))
      .mkString("[", ":", "]")
}
