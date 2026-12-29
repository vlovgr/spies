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

/**
  * The expected values are from version 1.2.5 of the Amazon ElastiCache client.
  */
final class HashAlgorithmSpec extends CatsEffectSuite {
  val keys: List[String] =
    List("a", "key", "user:12345:profile", "héllo€😀", "x" * 250)

  def assertHashes(algorithm: HashAlgorithm, expected: Long*) =
    assertEquals(keys.map(algorithm.hash), expected.toList)

  test("Crc") {
    assertHashes(HashAlgorithm.Crc, 26807L, 2704L, 30585L, 22608L, 2408L)
  }

  test("Fnv1_32") {
    assertHashes(HashAlgorithm.Fnv1_32, 84696446L, 1183067778L, 1289524702L, 906817014L, 3808180605L)
  }

  test("Fnv1_64") {
    assertHashes(HashAlgorithm.Fnv1_64, 2248259518L, 1804782626L, 959493310L, 3407552598L, 3586808541L)
  }

  test("Fnv1a_32") {
    assertHashes(HashAlgorithm.Fnv1a_32, 3826002220L, 1746258028L, 2159671652L, 1257172180L, 2640193613L)
  }

  test("Fnv1a_64") {
    assertHashes(HashAlgorithm.Fnv1a_64, 2248273036L, 911937772L, 2156746340L, 302541972L, 369318829L)
  }

  test("Ketama") {
    assertHashes(HashAlgorithm.Ketama, 2677777748L, 224031771L, 3533170981L, 1365398074L, 2685484562L)
  }

  test("Ketama can be used from several threads") {
    val keys = List.tabulate(10000)(n => s"key$n")
    val hashAll = IO(keys.map(HashAlgorithm.Ketama.hash))

    hashAll.flatMap(expected => List.fill(8)(hashAll).parSequence.assertEquals(List.fill(8)(expected)))
  }

  test("Native") {
    assertHashes(HashAlgorithm.Native, 97L, 106079L, 3665521651L, 403414657L, 1367921408L)
  }

  test("lift") {
    assertHashes(HashAlgorithm.lift(_.length.toLong), 1L, 3L, 18L, 8L, 250L)
  }
}
