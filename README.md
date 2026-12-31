# recwar-relay

Room list and message relay server for [RecWar Remake](https://github.com/bsorhann/recwar-remake). It contains no game files.

The match runs on the PC of the player who created the room (the host); this server only lists rooms and forwards messages. When the host leaves, it hands the match over to the player with the best connection.

## Hosting on Render

New > Web Service > this repository. Language `Node`, Build Command `npm install`, Start Command `npm start`, Instance Type **Free**.

- No new rooms can be created once outbound traffic reaches about 4 GB in a month (change it with the `LIMIT_GB` environment variable). The counter is approximate.
- Opening the address in a browser shows the number of rooms and the estimated traffic of the month.
- A free server sleeps when nobody uses it, so the first connection can take up to a minute.

## Running locally

`npm install`, then `npm start`. In the game, set Host to `ws://127.0.0.1:8080`.
