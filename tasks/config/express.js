/**
 * Launches Express server.
 *
 * ---------------------------------------------------------------
 *
 * This task will launch this repo's HTTP server.
 *
 * For usage docs see:
 *              https://github.com/ericclemmons/grunt-express-server
 */
module.exports = function(grunt) {
  grunt.config.set("express", {
    options: {
      background: false // keep in the foreground
    },
    dev: {
      options: {
        script: "app.js"
      }
    }
  });

  grunt.loadNpmTasks("grunt-p3x-express");
};
