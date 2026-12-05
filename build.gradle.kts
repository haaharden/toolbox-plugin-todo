plugins {
  id("toolbox.plugin.android")
}

android {
  namespace = "com.self.phonetodo"
}

toolboxPlugin {
  id = "todo"
  name = "待办与规划"
  version = "1.3.0"
  entryClass = "com.self.phonetodo.TodoPlugin"
  minHostApi = 1
  githubRepo = "haaharden/toolbox-plugin-todo"
}

dependencies {
  implementation(libs.okhttp)
  implementation("com.google.code.gson:gson:2.11.0")
}

tasks.withType<Test>().configureEach {
  inputs.dir(layout.projectDirectory.dir("contract/golden")).withPathSensitivity(PathSensitivity.RELATIVE)
}
