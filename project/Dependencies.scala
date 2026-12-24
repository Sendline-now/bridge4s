import sbt.*

object Dependencies {

  object Versions {
    val scala3     = "3.9.0"
    val scala3Next = "3.10.1"

    val catsEffect = "3.7.1"
    val fs2        = "3.16.0"
    val zio        = "2.1.28"
    val kyo        = "1.0.0-RC7"
    val rapid      = "2.10.0"
    val ox         = "1.1.3"

    val scalatest = "3.2.20"
  }

  object Cats {
    val kernel = "org.typelevel" %% "cats-effect-kernel" % Versions.catsEffect
    val effect = "org.typelevel" %% "cats-effect"        % Versions.catsEffect
    val fs2    = "co.fs2"        %% "fs2-core"           % Versions.fs2
  }

  object Zio {
    val zio     = "dev.zio" %% "zio"         % Versions.zio
    val streams = "dev.zio" %% "zio-streams" % Versions.zio
  }

  object Kyo {
    val core = ("io.getkyo" %% "kyo-core" % Versions.kyo).excludeAll(ExclusionRule("org.openjdk.jmh"))
  }

  object Rapid {
    val core = "com.outr" %% "rapid-core" % Versions.rapid
  }

  object Ox {
    val core = "com.softwaremill.ox" %% "core" % Versions.ox
  }

  object Testing {
    val scalatest = "org.scalatest" %% "scalatest" % Versions.scalatest
  }
}
