// AGP 9 compiles Kotlin itself (built-in Kotlin), so no Kotlin plugin is applied.
plugins {
    id("com.android.application") version "9.1.1" apply false
    id("com.android.library") version "9.1.1" apply false
}
