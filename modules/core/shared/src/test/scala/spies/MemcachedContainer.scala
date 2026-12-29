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
import cats.effect.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.Stream
import fs2.io.file.Files
import fs2.io.file.PosixPermissions
import fs2.io.process.ProcessBuilder
import scala.concurrent.duration.*

final class MemcachedContainer private (val address: SocketAddress[Host])

object MemcachedContainer {

  /**
    * Returns a running container, which also stops by itself after ten minutes.
    *
    * @param options the command line options for memcached
    * @param files the contents of files in the container, by path
    */
  def resource(
    options: List[String] = Nil,
    files: Map[String, String] = Map.empty
  ): Resource[IO, MemcachedContainer] = {
    val create =
      List("create", "--rm", "--publish", "127.0.0.1::11211", "memcached:1.6.15-alpine") ++
        List("timeout", "600", "memcached") ++ options

    Resource
      .make(docker(create*))(id => docker("rm", "--force", id).void)
      .evalTap(id => files.toList.traverse_ { case (path, content) => copy(id, path, content) })
      .evalTap(id => docker("start", id) >> waitUntilStarted(id))
      .evalMap(id => docker("port", id, "11211/tcp"))
      .map { address =>
        val port = Port.fromString(address.split(':').last).get
        new MemcachedContainer(SocketAddress(host"localhost", port))
      }
  }

  /**
    * Returns what the command writes to the standard output, or an error if it fails.
    */
  private def docker(arguments: String*): IO[String] =
    ProcessBuilder("docker", arguments.toList).spawn[IO].use { process =>
      for {
        outputs <- IO.both(
          process.stdout.through(fs2.text.utf8.decode).compile.string,
          process.stderr.through(fs2.text.utf8.decode).compile.string
        )
        (output, errors) = outputs
        exitValue <- process.exitValue
        _ <- IO.raiseWhen(exitValue != 0)(new RuntimeException(s"docker failed: $errors"))
      } yield output.trim
    }

  /**
    * Copies the content to a file, which has to be readable for the user in the container.
    */
  private def copy(
    id: String,
    path: String,
    content: String
  ): IO[Unit] =
    Files[IO].tempFile.use { file =>
      Stream.emit(content).through(Files[IO].writeUtf8(file)).compile.drain >>
        Files[IO].setPosixPermissions(file, PosixPermissions.fromString("rw-r--r--").get) >>
        docker("cp", file.toString, s"$id:$path").void
    }

  private def waitUntilStarted(id: String): IO[Unit] =
    docker("exec", id, "nc", "-z", "127.0.0.1", "11211").void
      .handleErrorWith(_ => IO.sleep(100.millis) >> waitUntilStarted(id))
      .timeout(30.seconds)
}
