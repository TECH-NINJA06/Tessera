plugins {
    id("com.android.library")
}

val media3 = "1.11.2"

android {
    namespace = "dev.tessera.player"
    compileSdk = 36
    defaultConfig {
        minSdk = 24
        consumerProguardFiles("consumer-rules.pro")
        buildConfigField("String", "SDK_VERSION", "\"0.1.0\"")
    }
    buildFeatures { buildConfig = true }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    testOptions {
        unitTests.all {
            // The beacon spec shared with the web player and the iOS SDK.
            it.systemProperty("tessera.beaconSpec", rootProject.file("../../player/fixtures/beacons.json").absolutePath)
        }
    }
}

dependencies {
    api("androidx.media3:media3-exoplayer:$media3")
    implementation("androidx.media3:media3-exoplayer-hls:$media3")
    implementation("androidx.media3:media3-exoplayer-dash:$media3")
    implementation("androidx.media3:media3-datasource:$media3")
    implementation("androidx.media3:media3-database:$media3")
    testImplementation("junit:junit:4.13.2")
    testImplementation("org.json:json:20180813")
}
