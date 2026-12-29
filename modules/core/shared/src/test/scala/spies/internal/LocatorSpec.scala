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

import com.comcast.ip4s.*
import munit.FunSuite
import spies.HashAlgorithm
import spies.KetamaKeyFormat

/**
  * The expected values are from version 1.2.5 of the Amazon ElastiCache client.
  */
final class LocatorSpec extends FunSuite {
  val names: Vector[String] =
    Vector("10.0.0.1:11211", "10.0.0.2:11211", "10.0.0.3:11212")

  val libmemcachedNames: Vector[String] =
    Vector("one.example.com", "two.example.com", "three.example.com:11212")

  /**
    * @param primary the index of the node for every key, starting with key-0
    * @param fallbacks the indexes of the other nodes to try for the first ten keys
    */
  def assertLocator(
    locator: Locator,
    hashAlgorithm: HashAlgorithm,
    primary: String,
    fallbacks: String
  ) = {
    val keys = List.tabulate(primary.length)(n => s"key-$n")

    assertEquals(
      keys.map(key => locator.primary(hashAlgorithm.hash(key))).mkString,
      primary
    )

    assertEquals(
      keys.take(10).map(key => locator.fallbacks(key, hashAlgorithm.hash(key)).mkString).mkString(","),
      fallbacks
    )
  }

  test("arrayModulo.Crc") {
    assertLocator(
      Locator.arrayModulo(3),
      HashAlgorithm.Crc,
      "2101202021122001012212012100121211020212001201112122101220201212212222201121021112022100101020201100" +
        "0021220022112002121112211101121001112120100021122002212002010201212120110010222010101112001102011202",
      "01,20,12,20,01,12,01,12,01,20"
    )
  }

  test("arrayModulo.Fnv1_32") {
    assertLocator(
      Locator.arrayModulo(3),
      HashAlgorithm.Fnv1_32,
      "2110022110120120120102211002100112200120021021021001202012120221211021011212202021020210020120120112" +
        "1201201201021010212101122001200221100210012020121221021021020112122020022121102120120120012102021002",
      "01,20,20,12,12,01,01,20,20,12"
    )
  }

  test("arrayModulo.Fnv1_64") {
    assertLocator(
      Locator.arrayModulo(3),
      HashAlgorithm.Fnv1_64,
      "0221100221012012012010022110211220011201210210210201202012121002022102200101121202101021101201201220" +
        "2012012012102121020201122001202110022102201212010110210210211220200101022121102120120120012102021002",
      "12,01,01,20,20,12,12,01,01,20"
    )
  }

  test("arrayModulo.Fnv1a_32") {
    assertLocator(
      Locator.arrayModulo(3),
      HashAlgorithm.Fnv1a_32,
      "0120201212211002210220121201010210210210200101120102212110102012012012021010212112200112200221100221" +
        "0202211010200101120102101021212012012012100221102112200112011021210210201012010110020221020112122020",
      "12,20,01,12,01,12,20,01,20,01"
    )
  }

  test("arrayModulo.Fnv1a_64") {
    assertLocator(
      Locator.arrayModulo(3),
      HashAlgorithm.Fnv1a_64,
      "2222222222111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111" +
        "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
      "01,01,01,01,01,01,01,01,01,01"
    )
  }

  test("arrayModulo.Ketama") {
    assertLocator(
      Locator.arrayModulo(3),
      HashAlgorithm.Ketama,
      "2212101011000200222001202111202121221202012121122122202010120202222120220120002101010121210122200021" +
        "1211120212020020212221212110101021000102102100022220121122002012210012121211011122100022201100200011",
      "01,01,20,01,20,12,20,12,20,20"
    )
  }

  test("arrayModulo.Native") {
    assertLocator(
      Locator.arrayModulo(3),
      HashAlgorithm.Native,
      "2012012012012012012012012012012012012012012012012012012012012012012012012012012012012012012012012012" +
        "2012012012012012012012012012012012012012012012012012012012012012012012012012012012012012012012012012",
      "01,12,20,01,12,20,01,12,20,01"
    )
  }

  test("ketama.Crc") {
    assertLocator(
      Locator.ketama(names, Vector.empty, HashAlgorithm.Crc),
      HashAlgorithm.Crc,
      "1020222200202211110222110000022122000012020011112220221111122022120012120100212200211001221200100122" +
        "2222000000222200000022200222000222222011000022222000002222022200222222002222220122221020002222020100",
      "1222222,0222222,2022222,0222222,2222222,2222222,2222222,2222222,0222222,0222222"
    )
  }

  test("ketama.Fnv1_32") {
    assertLocator(
      Locator.ketama(names, Vector.empty, HashAlgorithm.Fnv1_32),
      HashAlgorithm.Fnv1_32,
      "2222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222" +
        "0000000000000000000000000000002222222222222222222200000000000000000000000000000000000000000000000000",
      "2110211,2110211,2110211,2110211,2110211,2110211,2110211,2110211,2110211,2110211"
    )
  }

  test("ketama.Fnv1_64") {
    assertLocator(
      Locator.ketama(names, Vector.empty, HashAlgorithm.Fnv1_64),
      HashAlgorithm.Fnv1_64,
      "1111111111222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222" +
        "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
      "1112111,1112111,1112111,1112111,1112111,1112111,1112111,1112111,1112111,1112111"
    )
  }

  test("ketama.Fnv1a_32") {
    assertLocator(
      Locator.ketama(names, Vector.empty, HashAlgorithm.Fnv1a_32),
      HashAlgorithm.Fnv1a_32,
      "2222222212000000000000000000000000000000000000000000000000001111100000001100000000000000002200000000" +
        "2222111121112212111111112200221111111002211211110122220210222222221111122211111101100010210000110011",
      "2021010,2020110,2020010,2020010,2012000,2012000,2011000,2011000,1011002,2011002"
    )
  }

  test("ketama.Fnv1a_64") {
    assertLocator(
      Locator.ketama(names, Vector.empty, HashAlgorithm.Fnv1a_64),
      HashAlgorithm.Fnv1a_64,
      "1111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111" +
        "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
      "1111002,1111002,1111002,1111002,1111002,1111002,1111002,1111002,1111002,1111002"
    )
  }

  test("ketama.Ketama") {
    assertLocator(
      Locator.ketama(names, Vector.empty, HashAlgorithm.Ketama),
      HashAlgorithm.Ketama,
      "0101100011222121120110010110112122120001011212010110101110222010120202110220021201020122111221022110" +
        "0022202202010112101011010011222112020020100220001022022211212021022111212222220212211010121112100112",
      "0000201,1212122,0220100,1021021,1210201,0120200,0210000,0001101,1002000,1110012"
    )
  }

  test("ketama.Native") {
    assertLocator(
      Locator.ketama(names, Vector.empty, HashAlgorithm.Native),
      HashAlgorithm.Native,
      "2222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222" +
        "2222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222",
      "2121121,2121121,2121121,2121121,2121121,2121121,2121121,2121121,2121121,2121121"
    )
  }

  test("ketama.libmemcached") {
    assertLocator(
      Locator.ketama(libmemcachedNames, Vector.empty, HashAlgorithm.Ketama),
      HashAlgorithm.Ketama,
      "1012220211112020210121012002202102111011201200221111012221120101121012212002111010101111211010110122" +
        "1022002202021011121010111011112100020100211101210002102221022112001112000000202100101121101012212112",
      "1002011,0112220,1221221,2102120,2010001,2012201,0211110,2100011,1002222,1102102"
    )
  }

  test("ketama.weights(1, 2, 3)") {
    assertLocator(
      Locator.ketama(names, Vector(1, 2, 3), HashAlgorithm.Ketama),
      HashAlgorithm.Ketama,
      "1111110021222121120210211110212222122222211222210112121110222011120222110220021221220122121221222110" +
        "2022202202012112111011210212222212120220122222021022022211212222022111212222220222221011121112100212",
      "1000201,1212122,1220200,1021221,1212201,1120220,0212020,0021201,2022200,1110012"
    )
  }

  test("ketama.weights(1, 1, 1)") {
    assertLocator(
      Locator.ketama(names, Vector(1, 1, 1), HashAlgorithm.Ketama),
      HashAlgorithm.Ketama,
      "0101100011222121120110010110112122120001011212010110101110222010120202110220021201020122111221022110" +
        "0022202202010112101011010011222112020020100220001022022211212021022111212222220212211010121112100112",
      "0000201,1212122,0220100,1021021,1210201,0120200,0210000,0001101,1002000,1110012"
    )
  }

  test("ketama.weights(5, 1, 7)") {
    assertLocator(
      Locator.ketama(names, Vector(5, 1, 7), HashAlgorithm.Ketama),
      HashAlgorithm.Ketama,
      "0202000020222222100220000020212222220002222202210000000010222020220222210220020202020122120222222000" +
        "2022202202010222102022010222222222020020022220002022022221212022022101012222220222222020222222220212",
      "0000202,2222022,0220200,2020022,0200202,0220200,0220000,0000201,2022200,0210022"
    )
  }

  test("ketama.weights.Native") {
    assertLocator(
      Locator.ketama(names, Vector(1, 2, 3), HashAlgorithm.Native),
      HashAlgorithm.Native,
      "2222222222111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111" +
        "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
      "2012101,2012101,2012101,2012101,2012101,2012101,2012101,2012101,2012101,2012101"
    )
  }

  test("arrayModulo.negative") {
    assertEquals(Locator.arrayModulo(3).primary(-1L), 2)
  }

  test("arrayModulo.single") {
    val locator = Locator.arrayModulo(1)
    assertEquals(locator.primary(12345L), 0)
    assertEquals(locator.fallbacks("key", 12345L).toList, Nil)
  }

  test("ketamaName.Libmemcached") {
    def name(address: SocketAddress[Host]): String =
      Locator.ketamaName(KetamaKeyFormat.Libmemcached, address, ip = Some(ip"10.0.0.1"))

    assertEquals(name(SocketAddress(host"one.example.com", port"11211")), "one.example.com")
    assertEquals(name(SocketAddress(host"one.example.com", port"11212")), "one.example.com:11212")
    assertEquals(name(SocketAddress(host"10.0.0.2", port"11211")), "10.0.0.2")
  }

  test("ketamaName.Spymemcached") {
    def name(address: SocketAddress[Host], ip: Option[IpAddress]): String =
      Locator.ketamaName(KetamaKeyFormat.Spymemcached, address, ip)

    val address = SocketAddress(host"one.example.com", port"11211")
    assertEquals(name(address, Some(ip"10.0.0.1")), "10.0.0.1:11211")
    assertEquals(name(address, Some(ip"::1")), "[0:0:0:0:0:0:0:1]:11211")
    assertEquals(name(address, Some(ip"::ffff:10.0.0.1")), "10.0.0.1:11211")
    assertEquals(name(address, None), "one.example.com/<unresolved>:11211")
  }
}
