{%
  laika.firstHeaderAsTitle = false
  laika.template = "/helium/templates/landing.template.html"
%}

[![GitHub Actions](https://img.shields.io/github/actions/workflow/status/vlovgr/spies/ci.yml?branch=main)](https://github.com/vlovgr/spies/actions)
[![Version](https://img.shields.io/maven-central/v/com.magine/spies_3?label=version&color=orange)](https://index.scala-lang.org/vlovgr/spies)

Functional [Memcached](https://www.memcached.org) library based on [SpyMemcached](https://github.com/awslabs/aws-elasticache-cluster-client-memcached-for-java) and [Cats Effect](https://typelevel.org/cats-effect).

Project is under active development. Feedback and contributions welcome.

### Getting Started

To get started with [sbt](https://scala-sbt.org), add the following line to your `build.sbt` file.

```scala
libraryDependencies += "@ORGANIZATION@" %% "spies" % "@VERSION@"
```

Published for Scala @SCALA_PUBLISH_VERSIONS@.

For changes between versions, please refer to the [release notes](https://github.com/vlovgr/spies/releases).
