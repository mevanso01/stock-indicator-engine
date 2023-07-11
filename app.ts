import dotenv = require('dotenv')
dotenv.config()

import path = require("path");
import http = require('http');
import socketio = require('socket.io');
import express = require('express');
import { expressjwt as expressJwt } from 'express-jwt';
import expressHealthcheck = require('express-healthcheck');
import * as compression from 'compression';
import cors = require('cors');

require("express-async-errors");

if (process.env.NEWRELIC) {
  require('newrelic');
}

if (process.env.SEVGTRACK) {
  // eslint-disable-next-line @typescript-eslint/no-var-requires
  const SegfaultHandler = require('segfault-handler');
  SegfaultHandler.registerHandler('segv-crash.log');
}

import config = require("./config/Config");
import Server = require("./app/Server");

const WEBAPP_SOURCE = process.env.WEBAPP_SOURCE || '';

const app = express();
const httpServer = new http.Server(app);
const io = new socketio.Server(httpServer, {
  cors: {
    origin: [...WEBAPP_SOURCE.split(","), "http://localhost:3000"],
    methods: "*"
  }
});

const corsOptions = {
  "origin": [...WEBAPP_SOURCE.split(","), "http://localhost:3000"],
  "methods": "*",
  "preflightContinue": false,
  "optionsSuccessStatus": 204
}

app.use(cors(corsOptions));
app.use(express.json())
app.use('/health', expressHealthcheck());
app.use(compression());
app.set("view engine", "pug");

app.use(expressJwt({
  secret: process.env.JWT_SECRET,
  credentialsRequired: true,
  algorithms: ['HS256'],
  getToken: function fromHeaderOrQuerystring(req) {
    if (req.headers.authorization && req.headers.authorization.split(' ')[0] === 'Bearer') {
      return req.headers.authorization.split(' ')[1] || '';
    } else if (req.query && req.query.token) {
      return (req.query.token as string) || '';
    }
    return '';
  }
})
.unless({
  path: [
    '/',
    '/status',
    /stats[/].*/,
    /api[/]stats[/].*/,
    '/api/stats/',
    '/api/halt',
    '/api/filtered-alert',
    '/api/backup',
    '/api/connect',
    '/api/reset',
    '/api/daily_reset'
  ]
}));

// eslint-disable-next-line @typescript-eslint/no-unused-vars
app.use(function (err, req, res, next) {
  if (err.name === 'UnauthorizedError') {
    res.status(401).send('invalid_token');
  }
});

async function main() {
  app.get("/", (req, res) => {
    res.sendFile(path.join(__dirname, "./index.html"));
  });

  io.on("connection", socket => {
    console.log("a user connected");
    socket.on("disconnect", function() {
      console.log("user disconnected");
    });

    socket.on("ping", (/* data */) => {
      socket.emit("pong", "pong");
    });

    socket.on('type', data => {
      if (data === 'client') {
        socket.join('client')
      } else if (data === 'worker') {
        socket.join('worker')
      } else if (data === 'streamer') {
        socket.join('streamer')
      }
    })

    socket.on('auth', data => {
      const userid = data;
      if (!isNaN(userid)) {
        socket.join('user_' + userid);
      }
    })
  });

  httpServer.listen(config.get("port"), () => {
    console.info('Server is listening on ', config.get('port'))
  });

  const keepAliveTimeout = Number(process.env.KEEP_ALIVE_TIMEOUT);
  if (!isNaN(keepAliveTimeout) && keepAliveTimeout > 0) {
    httpServer.keepAliveTimeout = keepAliveTimeout * 1000;
    httpServer.headersTimeout = (keepAliveTimeout + 4) * 1000; // This should be bigger than `keepAliveTimeout + your server's expected response time`
  }

  // TODO: reactivate it later
  new Server(io, app);
}

main().catch(err => {
  throw err;
});


process.on('unhandledRejection', (reason) => {
  console.log('REASON', reason);
});