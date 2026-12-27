# Overview

Functional [Memcached](https://www.memcached.org) library for [Scala](https://www.scala-lang.org) based on [SpyMemcached](https://github.com/awslabs/aws-elasticache-cluster-client-memcached-for-java) and [Cats Effect](https://typelevel.org/cats-effect).

- Supports [connecting](features/connecting.md) to Memcached servers, with consistent hashing and auto discovery.
- Supports [updating](features/updating.md) values using check-and-set (CAS) with configurable retries of failures.
- Provides [codecs](features/codecs.md) for common types, and [circe](integrations/circe.md) codecs for JSON in a separate module.
- Includes an in-memory Memcached implementation, to be used for [testing](features/testing.md) purposes.

Documentation is kept up-to-date, currently documenting v@VERSION@ on Scala @SCALA_DOCS_VERSION@.

## Getting Started

To get started with [sbt](https://scala-sbt.org), add the following line to your `build.sbt` file.

```scala
libraryDependencies += "@ORGANIZATION@" %% "spies" % "@VERSION@"
```

Published for Scala @SCALA_PUBLISH_VERSIONS@.

For changes between versions, please refer to the [release notes](https://github.com/vlovgr/spies/releases).

Storing and updating values is covered in the [introduction](introduction.md).

## Dependencies

Refer to the table below for dependencies and version support across modules.

| Module        | Dependencies                                                                                                     | Scala                          |
| ------------- | ---------------------------------------------------------------------------------------------------------------- | ------------------------------ |
| `spies`       | cats-effect-std @CATS_EFFECT_VERSION@, elasticache-java-cluster-client @ELASTICACHE_JAVA_CLUSTER_CLIENT_VERSION@ | Scala @SCALA_PUBLISH_VERSIONS@ |
| `spies-circe` | `spies` and circe-parser @CIRCE_VERSION@                                                                         | Scala @SCALA_PUBLISH_VERSIONS@ |

## Compatibility

Backwards binary-compatibility for the library is guaranteed between minor and patch versions.

Version `@MAJOR_VERSION@.a.b` is backwards binary-compatible with `@MAJOR_VERSION@.c.d` for any `a.b > c.d`.

Note binary-compatibility is not guaranteed between milestone releases.

## Signatures

Stable release artifacts are signed with the [`21D2 FA51 0254 34CF`](https://keys.openpgp.org/search?q=547F96156D0026911ED72BA121D2FA51025434CF) key.

## Snapshots

To use the latest snapshot release, add the following lines to your `build.sbt` file.

```scala
resolvers += Resolver.sonatypeCentralSnapshots

libraryDependencies += "@ORGANIZATION@" %% "spies" % "@SNAPSHOT_VERSION@"
```

## Participation

Everyone is expected to follow the [Typelevel Code of Conduct](https://typelevel.org/code-of-conduct/) as described [here](https://github.com/vlovgr/spies/blob/main/.github/CODE_OF_CONDUCT.md).

## License

The library is distributed under the [Apache License, Version 2.0](https://github.com/vlovgr/spies/blob/main/license.txt).

Created by [Viktor Rudebeck](https://github.com/vlovgr) at [Magine Pro](https://github.com/maginepro) and independently maintained since 2026.
