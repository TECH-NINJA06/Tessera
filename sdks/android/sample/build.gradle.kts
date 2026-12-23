import java.util.Properties

plugins {
    id("com.android.application")
}

// Release signing: put storeFile/storePassword/keyAlias/keyPassword in sdks/android/keystore.properties (ignored by
// git) or the TESSERA_KEYSTORE_* environment variables; without them release builds are unsigned.
val signing = Properties().apply {
    rootProject.file("keystore.properties").takeIf { it.exists() }?.inputStream()?.use { load(it) }
    System.getenv("TESSERA_KEYSTORE_FILE")?.let { setProperty("storeFile", it) }
    System.getenv("TESSERA_KEYSTORE_PASSWORD")?.let { setProperty("storePassword", it) }
    System.getenv("TESSERA_KEY_ALIAS")?.let { setProperty("keyAlias", it) }
    System.getenv("TESSERA_KEY_PASSWORD")?.let { setProperty("keyPassword", it) }
}

android {
    namespace = "dev.tessera.sample"
    compileSdk = 36
    defaultConfig {
        applicationId = "dev.tessera.sample"
        minSdk = 24
        targetSdk = 36
        versionCode = 1
        versionName = "0.1.0"
        buildConfigField("String", "DEFAULT_EDGE", "\"${providers.gradleProperty("tessera.edge").getOrElse("https://play.example.com")}\"")
        // Optional: your backend endpoint that returns {"token": "..."} for the signed-in viewer.
        buildConfigField("String", "TOKEN_URL", "\"${providers.gradleProperty("tessera.tokenUrl").getOrElse("")}\"")
    }
    buildFeatures { buildConfig = true }
    signingConfigs {
        if (signing.getProperty("storeFile") != null) {
            create("release") {
                storeFile = file(signing.getProperty("storeFile"))
                storePassword = signing.getProperty("storePassword")
                keyAlias = signing.getProperty("keyAlias")
                keyPassword = signing.getProperty("keyPassword")
            }
        }
    }
    buildTypes {
        release {
            isMinifyEnabled = true
            isShrinkResources = true
            proguardFiles(getDefaultProguardFile("proguard-android-optimize.txt"), "proguard-rules.pro")
            signingConfigs.findByName("release")?.let { signingConfig = it }
        }
    }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
}

dependencies {
    implementation(project(":tessera-player"))
    implementation("androidx.media3:media3-ui:1.11.2")
}
