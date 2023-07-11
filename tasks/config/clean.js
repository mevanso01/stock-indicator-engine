/**
 * Clean files and folders.
 *
 * ---------------------------------------------------------------
 *
 * This grunt task is configured to clean out auto-generated JS files.
 *
 * For usage docs see:
 *              https://github.com/gruntjs/grunt-contrib-clean
 */
module.exports = function(grunt) {
  grunt.config.set("clean", {
    js: [
      "app.js",
      "app.js.map",
      "api/**/*.js",
      "api/**/*.js.map",
      "app/**/*.js",
      "app/**/*.js.map",
      "config/**/*.js",
      "config/**/*.js.map",
      "test/**/*.js",
      "test/**/*.js.map",
      "datastream/**/*.js",
      "datastream/**/*.js.map",
      "types/**/*.js",
      "types/**/*.js.map",
      "mockApp.js",
      "mockApp.js.map"
    ]
  });

  grunt.loadNpmTasks("grunt-contrib-clean");
};
