// pm2 processes of the monitor: pm2 start ecosystem.config.js
const path = require('path');
const here = __dirname;

module.exports = {
  apps: [
    {
      name: 'mc-observer',
      cwd: here,
      script: path.join(here, 'observer', 'observer'),
      args: ['-config', path.join(here, 'config.yaml')],
      interpreter: 'none',
      autorestart: true,
      restart_delay: 5000,
      kill_timeout: 60000,          // SIGINT, then up to 60 s to flush open Parquet windows
      max_restarts: 1000,
      time: true,
    },
    {
      name: 'mc-aggregator',
      cwd: path.join(here, 'aggregator'),
      // run_capped.sh limits the address space and thereby the memory of the aggregator
      script: path.join(here, 'aggregator', 'run_capped.sh'),
      args: ['--config', path.join(here, 'config.yaml')],
      interpreter: 'none',
      autorestart: true,
      restart_delay: 30000,
      max_restarts: 1000,
      time: true,
    },
  ],
};
