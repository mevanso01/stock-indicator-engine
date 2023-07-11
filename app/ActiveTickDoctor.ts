 class ActiveTickDoctor {
  _eb: any;
  _config: any;
  constructor(eb, config) {
    this._eb = eb;
    this._config = config;
  }

  rebuildInstance () {
    this._eb.rebuildEnvironment({
      EnvironmentName: this._config.get("activeTickEnvironmentName")
    }, function (err/*, data*/) {
      if (err) {
        console.log("ActiveTickDoctor.rebuildInstance() encounterd an error: ", err);
        return;
      }
      else {
        // success
      }
    });
  }
}
export = ActiveTickDoctor