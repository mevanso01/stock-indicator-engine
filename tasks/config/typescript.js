/**
 * Compile TypeScript files to JavaScript.
 *
 * ---------------------------------------------------------------
 *
 * Compiles TypeScript files into Javascript using "grunt-ts".
 *
 * For usage docs see:
 *              https://github.com/grunt-ts/grunt-ts/
 */
module.exports = function(grunt) {
  grunt.config.set("ts", {
    // use to override the default options, See: http://gruntjs.com/configuring-tasks#options
    // these are the default options to the typescript compiler for grunt-ts:
    // see `tsc --help` for a list of supported options.
    options: {
      compile: true,
      comments: false,
      target: "es3",
      module: "amd",
      sourceMap: true,
      sourceRoot: "",
      mapRoot: "",
      declaration: false,
      htmlModuleTemplate: "My.Module.<%= filename %>",
      htmlVarTemplate: "<%= ext %>"
    },
    // a particular target
    dev: {
      // The source typescript files, http://gruntjs.com/configuring-tasks#files
      src: [
        "app.ts",
        "mockApp.ts",
        "api/**/*.ts",
        "app/**/*.ts",
        "config/**/*.ts",
        "test/**/*.ts",
        "datastream/**/*.ts",
        "types/**/*.ts"
      ],
      // If specified, watches this directory for changes, and re-runs the current target
      watch: "",
      // use to override the grunt-ts project options above for this target
      options: {
        module: "commonjs"
      }
    }
  });

  grunt.loadNpmTasks("grunt-ts");
};
