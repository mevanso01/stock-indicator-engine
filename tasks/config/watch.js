/**
 * Reloads specified tasks upon file changes.
 *
 * ---------------------------------------------------------------
 *
 * This task reloads the dev server whenever generated JS changes.
 *
 * For usage docs see:
 *              https://github.com/gruntjs/grunt-contrib-watch
 */
module.exports = function(grunt) {
  grunt.config.set("watch", {
    express: {
      files: [
        "app.js",
        "mockApp.js",
        "test/**/*.js",
        "api/**/*.js",
        "datastream/**/*.js",
        "types/**/*.js",
        "app/**/*.js",
        "config/**/*.js"
      ],
      tasks: ["express:dev"],
      options: {
        spawn: true,
        interrupt: true,
        atBegin: true
      }
    }
  });

  grunt.loadNpmTasks("grunt-contrib-watch");
};
