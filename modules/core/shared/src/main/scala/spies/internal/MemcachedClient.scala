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

import cats.effect.kernel.Async
import cats.syntax.all.*
import scala.concurrent.duration.*
import scodec.bits.ByteVector
import spies.CasRetryPolicy
import spies.Codec
import spies.Memcached
import spies.MemcachedError
import spies.Transcoder
import spies.Transcoder.Encoded
import spies.internal.Ascii.Reply
import spies.internal.Ascii.Request
import spies.internal.expiry.*

private[spies] final class MemcachedClient[F[_]](
  cluster: Cluster[F],
  casRetryPolicy: CasRetryPolicy[F],
  maxValueSize: Int,
  transcoder: Transcoder[F]
)(
  implicit F: Async[F]
) extends Memcached[F] {
  override def access[A](
    key: String
  )(
    implicit codec: Codec[A]
  ): F[(Option[A], (A, Duration) => F[Boolean])] =
    gets[A](key).map {
      case None =>
        (None, (value, expiry) => add(key, value, expiry))
      case Some((a, casId)) =>
        (Some(a), (value, expiry) => sets(key, value, expiry, casId))
    }

  override def add[A](
    key: String,
    value: A,
    expiry: Duration
  )(
    implicit codec: Codec[A]
  ): F[Boolean] =
    store(key, value, expiry)(Ascii.add).flatMap {
      case Reply.Stored => F.pure(true)
      case Reply.Exists | Reply.NotStored => F.pure(false)
      case reply => raiseError(s"add(key = $key, value = $value, expiry = $expiry)", reply)
    }

  private def decode[A](value: Reply.Value, codec: Codec[A]): F[A] =
    transcoder
      .decode(value.flags, value.bytes)
      .flatMap(bytes => F.fromEither(codec.decode(bytes)))

  override def delete(key: String): F[Boolean] =
    cluster.execute(key)(key => F.pure(Ascii.delete(key))).flatMap {
      case Reply.Deleted => F.pure(true)
      case Reply.NotFound => F.pure(false)
      case reply => raiseError(s"delete(key = $key)", reply)
    }

  override def get[A](
    key: String
  )(
    implicit codec: Codec[A]
  ): F[Option[A]] =
    cluster.execute(key)(key => F.pure(Ascii.get(key))).flatMap {
      case value: Reply.Value => decode(value, codec).map(_.some)
      case Reply.End => F.pure(none)
      case reply => raiseError(s"get(key = $key)", reply)
    }

  private def gets[A](
    key: String
  )(
    implicit codec: Codec[A]
  ): F[Option[(A, Long)]] =
    cluster.execute(key)(key => F.pure(Ascii.gets(key))).flatMap {
      case value: Reply.Value => decode(value, codec).map(a => (a, value.casId).some)
      case Reply.End => F.pure(none)
      case reply => raiseError(s"gets(key = $key)", reply)
    }

  override def getAndSet[A](
    key: String,
    value: A,
    expiry: Duration
  )(
    implicit codec: Codec[A]
  ): F[Option[A]] =
    getAndUpdate(key, expiry)(_ => value)

  override def getAndUpdate[A](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => A
  )(
    implicit codec: Codec[A]
  ): F[Option[A]] =
    modify(key, expiry)((oa: Option[A]) => (f(oa), oa))

  override def getOrElse[A](
    key: String,
    default: => A
  )(
    implicit codec: Codec[A]
  ): F[A] =
    get(key).map(_.getOrElse(default))

  override def modify[A, B](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => (A, B)
  )(
    implicit codec: Codec[A]
  ): F[B] =
    modifyOption(key, expiry) { (oa: Option[A]) =>
      val (fa, fb) = f(oa)
      (Some(fa), fb)
    }

  override def modifyOption[A, B](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => (Option[A], B)
  )(
    implicit codec: Codec[A]
  ): F[B] =
    modifyOption(key) { (oa: Option[A]) =>
      val (fa, fb) = f(oa)
      (fa.tupleRight(expiry), fb)
    }

  override def modifyOption[A, B](
    key: String
  )(
    f: Option[A] => (Option[(A, Duration)], B)
  )(
    implicit codec: Codec[A]
  ): F[B] =
    F.tailRecM(1) { attempts =>
      gets[A](key).flatMap {
        case None =>
          f(none) match {
            case (Some((fa, expiry)), fb) =>
              add(key, fa, expiry).flatMap {
                case false =>
                  casRetryPolicy.delay(key, attempts).flatMap {
                    case Some(duration) =>
                      F.sleep(duration).as(Left(attempts + 1))
                    case None =>
                      F.raiseError(
                        MemcachedError(
                          s"modifyOption(key = $key) retries stopped after $attempts attempts"
                        )
                      )
                  }
                case true =>
                  F.pure(Right(fb))
              }

            case (None, fb) =>
              F.pure(Right(fb))
          }

        case Some((a, casId)) =>
          f(a.some) match {
            case (Some((fa, expiry)), fb) =>
              sets(key, fa, expiry, casId).flatMap {
                case false =>
                  casRetryPolicy.delay(key, attempts).flatMap {
                    case Some(duration) =>
                      F.sleep(duration).as(Left(attempts + 1))
                    case None =>
                      F.raiseError(
                        MemcachedError(
                          s"modifyOption(key = $key) retries stopped after $attempts attempts"
                        )
                      )
                  }
                case true =>
                  F.pure(Right(fb))
              }

            case (None, fb) =>
              F.pure(Right(fb))
          }
      }
    }

  private def raiseError[A](operation: String, reply: Reply): F[A] =
    F.raiseError {
      reply match {
        case Reply.Error(message) =>
          MemcachedError(s"Memcached $operation failed: $message")
        case Reply.Failure(message, cause) =>
          MemcachedError(s"Memcached $operation failed: $message", cause)
        case reply =>
          MemcachedError(s"Memcached $operation failed: unexpected reply $reply")
      }
    }

  override def set[A](
    key: String,
    value: A,
    expiry: Duration
  )(
    implicit codec: Codec[A]
  ): F[Unit] =
    store(key, value, expiry)(Ascii.set).flatMap {
      case Reply.Stored => F.unit
      case reply => raiseError(s"set(key = $key, value = $value, expiry = $expiry)", reply)
    }

  private def sets[A](
    key: String,
    value: A,
    expiry: Duration,
    casId: Long
  )(
    implicit codec: Codec[A]
  ): F[Boolean] =
    store(key, value, expiry)(Ascii.cas(_, _, _, _, casId)).flatMap {
      case Reply.Stored => F.pure(true)
      case Reply.Exists | Reply.NotFound => F.pure(false)
      case reply =>
        raiseError(s"sets(key = $key, value = $value, expiry = $expiry, casId = $casId)", reply)
    }

  private def store[A](
    key: String,
    value: A,
    expiry: Duration
  )(
    request: (Array[Byte], Int, Int, ByteVector) => Request
  )(
    implicit codec: Codec[A]
  ): F[Reply] =
    expiryTime[F](expiry).flatMap { expiryTime =>
      cluster.execute(key) { key =>
        F.defer(transcoder.encode(codec.encode(value))).flatMap { case Encoded(flags, bytes) =>
          if (bytes.length <= maxValueSize) F.pure(request(key, flags, expiryTime, bytes))
          else
            F.raiseError(
              MemcachedError(s"the value is ${bytes.length} bytes, and the maximum is $maxValueSize bytes")
            )
        }
      }
    }

  override def touch(key: String, expiry: Duration): F[Boolean] =
    expiryTime[F](expiry).flatMap { expiryTime =>
      cluster.execute(key)(key => F.pure(Ascii.touch(key, expiryTime))).flatMap {
        case Reply.Touched => F.pure(true)
        case Reply.NotFound => F.pure(false)
        case reply => raiseError(s"touch(key = $key, expiry = $expiry)", reply)
      }
    }

  override def tryModify[A, B](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => (A, B)
  )(
    implicit codec: Codec[A]
  ): F[Option[B]] =
    gets[A](key).flatMap {
      case None =>
        val (fa, fb) = f(none)
        add(key, fa, expiry).map {
          case false => none
          case true => fb.some
        }

      case Some((a, casId)) =>
        val (fa, fb) = f(a.some)
        sets(key, fa, expiry, casId).map {
          case false => none
          case true => fb.some
        }
    }

  override def tryUpdate[A](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => A
  )(
    implicit codec: Codec[A]
  ): F[Boolean] =
    tryModify(key, expiry)((oa: Option[A]) => (f(oa), true))
      .map(_.getOrElse(false))

  override def update[A](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => A
  )(
    implicit codec: Codec[A]
  ): F[Unit] =
    modify(key, expiry)((oa: Option[A]) => (f(oa), ()))

  override def updateOption[A](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => Option[A]
  )(
    implicit codec: Codec[A]
  ): F[Unit] =
    modifyOption(key, expiry)((oa: Option[A]) => (f(oa), ()))

  override def updateOption[A](
    key: String
  )(
    f: Option[A] => Option[(A, Duration)]
  )(
    implicit codec: Codec[A]
  ): F[Unit] =
    modifyOption(key)((oa: Option[A]) => (f(oa), ()))

  override def updateAndGet[A](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => A
  )(
    implicit codec: Codec[A]
  ): F[A] =
    modify(key, expiry) { (oa: Option[A]) =>
      val foa = f(oa)
      (foa, foa)
    }
}
