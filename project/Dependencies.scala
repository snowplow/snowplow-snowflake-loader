/*
 * Copyright (c) 2014-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd.,
 * under the terms of the Snowplow Limited Use License Agreement, Version 1.1
 * located at https://docs.snowplow.io/limited-use-license-1.1
 * BY INSTALLING, DOWNLOADING, ACCESSING, USING OR DISTRIBUTING ANY PORTION
 * OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */
import sbt._

object Dependencies {

  object V {
    // Snowplow libraries
    val streams = "0.29.0"

    // Scala and FP core
    val catsEffect = "3.5.0"
    val http4s     = "0.23.15"
    val decline    = "2.4.1"
    val circe      = "0.14.3"
    val doobie     = "1.0.0-RC4"

    // Snowflake
    val snowflake     = "4.4.3-unshaded"
    val snowflakeJdbc = "3.25.1"

    // Cloud SDKs
    val awsSdk2 = "2.54.18"

    // Logging, and the JAXB API the JDK no longer bundles
    val slf4j = "2.0.17"
    val jaxb  = "2.3.1"

    // Versions held above what something upstream asks for, to keep a vulnerable copy out of the
    // images. See securityOverrides and kafkaSecurityOverrides below for where each one applies.
    val netty         = "4.1.138.Final"
    val jackson       = "2.22.4"
    val bouncycastle  = "1.85"
    val grpcNetty     = "1.83.0"
    val aircompressor = "2.0.3"
    val guava         = "33.7.2-jre"
    val hadoopGuava   = "1.6.0"
    val jsoup         = "1.23.2"
    val snappy        = "1.1.10.9"
    val azureSdk      = "1.18.7"
    val opentelemetry = "1.67.0"

    // Test only
    val specs2           = "4.20.0"
    val catsEffectSpecs2 = "1.5.0"

    // Compiler plugins
    val betterMonadicFor = "0.3.1"
  }

  // Snowplow libraries
  val streamsCore = "com.snowplowanalytics" %% "streams-core" % V.streams
  val kinesis     = "com.snowplowanalytics" %% "kinesis"      % V.streams
  // org.lz4:lz4-java is replaced by its at.yawk.lz4 fork, which this module also brings in
  val kafka   = "com.snowplowanalytics" %% "kafka"          % V.streams exclude ("org.lz4", "lz4-java")
  val pubsub  = "com.snowplowanalytics" %% "pubsub"         % V.streams
  val loaders = "com.snowplowanalytics" %% "loaders-common" % V.streams
  val runtime = "com.snowplowanalytics" %% "runtime-common" % V.streams

  // Scala and FP core
  val http4sCirce       = "org.http4s"   %% "http4s-circe"         % V.http4s
  val decline           = "com.monovore" %% "decline-effect"       % V.decline
  val circeGenericExtra = "io.circe"     %% "circe-generic-extras" % V.circe
  val doobie            = "org.tpolecat" %% "doobie-core"          % V.doobie

  // Snowflake
  val snowflakeIngest =
    ("net.snowflake" % "snowflake-ingest-sdk" % V.snowflake).excludeAll(ExclusionRule(organization = "org.apache.iceberg"))
  val snowflakeJdbc = "net.snowflake" % "snowflake-jdbc-thin" % V.snowflakeJdbc

  // Cloud SDKs
  val stsSdk2 = "software.amazon.awssdk" % "sts" % V.awsSdk2

  // Logging, and the JAXB API the JDK no longer bundles
  val slf4j      = "org.slf4j"      % "slf4j-simple" % V.slf4j
  val julToSlf4j = "org.slf4j"      % "jul-to-slf4j" % V.slf4j
  val jaxb       = "javax.xml.bind" % "jaxb-api"     % V.jaxb

  // Artifacts named only to force a version up; grouped into securityOverrides and
  // kafkaSecurityOverrides below
  val nettyCodecHttp2   = "io.netty"                     % "netty-codec-http2"   % V.netty
  val nettyHandlerProxy = "io.netty"                     % "netty-handler-proxy" % V.netty
  val jacksonDatabind   = "com.fasterxml.jackson.core"   % "jackson-databind"    % V.jackson
  val bcpkix            = "org.bouncycastle"             % "bcpkix-jdk18on"      % V.bouncycastle
  val grpcNettyShaded   = "io.grpc"                      % "grpc-netty-shaded"   % V.grpcNetty
  val aircompressor     = "io.airlift"                   % "aircompressor"       % V.aircompressor
  val guava             = "com.google.guava"             % "guava"               % V.guava
  val hadoopGuava       = "org.apache.hadoop.thirdparty" % "hadoop-shaded-guava" % V.hadoopGuava
  val jsoup             = "org.jsoup"                    % "jsoup"               % V.jsoup
  val snappy            = "org.xerial.snappy"            % "snappy-java"         % V.snappy
  val azureIdentity     = "com.azure"                    % "azure-identity"      % V.azureSdk
  val opentelemetryApi  = "io.opentelemetry"             % "opentelemetry-api"   % V.opentelemetry
  val nettyResolverDns  = "io.netty"                     % "netty-resolver-dns"  % V.netty
  // Only the macOS native jar is on the classpath, so pin that classifier rather than the bare artifact
  val nettyResolverDnsMacos = ("io.netty" % "netty-resolver-dns-native-macos" % V.netty).classifier("osx-x86_64")

  // Test only
  val specs2            = "org.specs2"    %% "specs2-core"                % V.specs2           % Test
  val catsEffectSpecs2  = "org.typelevel" %% "cats-effect-testing-specs2" % V.catsEffectSpecs2 % Test
  val catsEffectTestkit = "org.typelevel" %% "cats-effect-testkit"        % V.catsEffect       % Test

  // Compiler plugins
  val betterMonadicFor = "com.olegpy" %% "better-monadic-for" % V.betterMonadicFor

  // Security overrides. An entry is needed only while it still evicts something: once the upstream
  // catches up, delete it. To check, drop the line and compare the resolved runtime classpath
  // before and after; reading the dependency tree for eviction markers is unreliable, because sbt
  // truncates long lines.
  //
  // securityOverrides is appended to coreDependencies, so every app picks it up through its
  // dependency on core. snowflake-ingest-sdk brings in the Netty family (via grpc-netty; naming
  // netty-codec-http2 and netty-handler-proxy pulls the rest of the family up alongside),
  // bcpkix-jdk18on (naming it pulls bcprov and bcutil up alongside), aircompressor,
  // hadoop-shaded-guava and snappy-java. snowflake-ingest-sdk and snowflake-jdbc-thin bring in
  // grpc-netty-shaded (naming it pulls grpc-api, grpc-core and grpc-util up alongside), and the
  // Google client libraries they depend on bring in guava. snowflake-jdbc-thin brings in jsoup.
  // common-streams brings in jackson-databind; naming it pulls jackson-core up alongside.
  // google-cloud-storage (via snowflake-ingest-sdk and snowflake-jdbc-thin) and common-streams'
  // google-cloud-pubsub bring in opentelemetry-api; naming it pulls opentelemetry-context and
  // opentelemetry-common up alongside.
  val securityOverrides = Seq(
    nettyCodecHttp2,
    nettyHandlerProxy,
    jacksonDatabind,
    bcpkix,
    grpcNettyShaded,
    aircompressor,
    guava,
    hadoopGuava,
    jsoup,
    snappy,
    opentelemetryApi
  )

  // common-streams' kafka module brings in azure-identity, which brings in reactor-netty and with it
  // netty-resolver-dns and its macOS native. Naming azure-identity pulls azure-core,
  // azure-core-http-netty, msal4j and netty-tcnative up alongside.
  val kafkaSecurityOverrides = Seq(
    azureIdentity,
    nettyResolverDns,
    nettyResolverDnsMacos
  )

  val coreDependencies = Seq(
    streamsCore,
    loaders,
    runtime,
    http4sCirce,
    decline,
    snowflakeIngest,
    snowflakeJdbc,
    julToSlf4j,
    doobie,
    circeGenericExtra,
    specs2,
    catsEffectSpecs2,
    catsEffectTestkit,
    slf4j % Test
  ) ++ securityOverrides

  val kafkaDependencies = Seq(
    kafka,
    slf4j % Runtime,
    jaxb  % Runtime,
    specs2,
    catsEffectSpecs2
  ) ++ kafkaSecurityOverrides

  val pubsubDependencies = Seq(
    pubsub,
    jaxb  % Runtime,
    slf4j % Runtime,
    specs2,
    catsEffectSpecs2
  )

  val kinesisDependencies = Seq(
    kinesis,
    jaxb    % Runtime,
    slf4j   % Runtime,
    stsSdk2 % Runtime,
    specs2,
    catsEffectSpecs2
  )

}
