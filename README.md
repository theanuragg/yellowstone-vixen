# onlyfoundersdotfun heimdall

a comprehensive blockchain indexing and trading system for solana tokens, featuring real-time trade tracking, websocket streaming, and api endpoints for managing base mint tracking.

## quick start

### prerequisites
- docker and docker compose
- public ip: `64.23.227.83`

### deploy services
```bash
# start all services
docker-compose up -d

# check service status
docker-compose ps

# view logs
docker-compose logs -f
```

## api endpoints

base url: `http://64.23.227.83`

### health check
```bash
get /v1/health
```
**response:** `ok`

### track base mint
```bash
post /api/v1/track-mint
content-type: application/json

{
  "base_mint": "ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq"
}
```

**response:**
```json
{
  "success": true,
  "message": "successfully added base_mint ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq to tracking"
}
```

### untrack base mint
```bash
post /api/v1/untrack-mint
content-type: application/json

{
  "base_mint": "ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq"
}
```

**response:**
```json
{
  "success": true,
  "message": "successfully removed base_mint ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq from tracking"
}
```

### get tracked mints
```bash
get /api/v1/tracked-mints
```

**response:**
```json
{
  "success": true,
  "mints": [
    "ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq",
    "diaeufn5ryqberurbmn2safh2nun2yshunxme1k7x4hfm"
  ]
}
```

### get recent trades
```bash
get /api/v1/trades/{mint}?limit=100&offset=0&start_time=1640995200&end_time=1641081600
```

**parameters:**
- `mint`: base mint address
- `limit`: number of trades to return (max 1000, default 100)
- `offset`: number of trades to skip (default 0)
- `start_time`: unix timestamp (seconds) for start time
- `end_time`: unix timestamp (seconds) for end time

**response:**
```json
[
  {
    "traderaddress": "hmsod1wzyubrb6rc2nfxoe7zaq5zszjrvww6wfbuy77x",
    "time": 1640995200000,
    "pooladdress": "f9emfgcs3aknh66qbdcqhe55bclyshrgyvlzb93secb",
    "amountin": "77700",
    "amountout": "2784928531",
    "basemint": "ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq",
    "quotemint": "so11111111111111111111111111111111111111112",
    "type": "buy"
  }
]
```

### get trade by id
```bash
get /api/v1/trades/id/{id}
```

**response:**
```json
{
  "traderaddress": "hmsod1wzyubrb6rc2nfxoe7zaq5zszjrvww6wfbuy77x",
  "time": 1640995200000,
  "pooladdress": "f9emfgcs3aknh66qbdcqhe55bclyshrgyvlzb93secb",
  "amountin": "77700",
  "amountout": "2784928531",
  "basemint": "ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq",
  "quotemint": "so11111111111111111111111111111111111111112",
  "type": "buy"
}
```

### get klines data
```bash
get /api/v1/klines/{mint}?interval=1m&start_time=1640995200&end_time=1641081600
```

**parameters:**
- `mint`: base mint address
- `interval`: time interval (1m, 5m, 15m, 1h, 4h, 1d)
- `start_time`: unix timestamp (seconds) for start time
- `end_time`: unix timestamp (seconds) for end time

## websocket endpoints

websocket url: `ws://64.23.227.83:8002/`

### connect to websocket
```javascript
const ws = new websocket('ws://165.22.248.116:8002/');

ws.onopen = function() {
    console.log('connected to websocket');
};

ws.onmessage = function(event) {
    const data = json.parse(event.data);
    console.log('received trade:', data);
};
```

### subscribe to base mint
```javascript
// subscribe to trades for a specific base mint
ws.send(json.stringify({
    type: 'subscribe',
    base_mint: 'ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq'
}));
```

### unsubscribe from base mint
```javascript
// unsubscribe from trades for a specific base mint
ws.send(json.stringify({
    type: 'unsubscribe',
    base_mint: 'ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq'
}));
```

### websocket message format
**incoming trade data:**
```json
{
  "type": "trade",
  "data": {
    "traderaddress": "hmsod1wzyubrb6rc2nfxoe7zaq5zszjrvww6wfbuy77x",
    "time": 1640995200000,
    "pooladdress": "f9emfgcs3aknh66qbdcqhe55bclyshrgyvlzb93secb",
    "amountin": "77700",
    "amountout": "2784928531",
    "basemint": "ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq",
    "quotemint": "so11111111111111111111111111111111111111112",
    "tradetype": "buy"
  }
}
```

## architecture

### services
- **api**: rest api server (port 8001)
- **websocket**: websocket server (port 8002)
- **core**: blockchain indexer and event processor
- **db processor**: database operations and trade storage
- **klines engine**: candlestick data processing
- **nginx**: reverse proxy and load balancer

### data flow
1. **core service** monitors blockchain for swap events
2. **events** are sent to redis streams (`damm:swap`, `dbc:swap`)
3. **klines engine** processes trades and stores in database
4. **db processor** handles database operations
5. **websocket** streams real-time trade data to clients
6. **api** provides rest endpoints for data access

## configuration

### environment variables
- `redis_url`: redis connection string
- `database_url`: postgresql connection string
- `rust_log`: logging level

### redis streams
- `damm:swap`: damm v2 swap events
- `dbc:swap`: dbc swap events
- `dbc:base_mints`: tracked base mint addresses

## database schema

### trades table
- `id`: primary key
- `base_mint`: token mint address
- `pool_address`: pool contract address
- `time`: trade timestamp
- `amount_in`: input amount
- `amount_out`: output amount
- `trader_address`: trader wallet address
- `trade_type`: "buy" or "sell"

## deployment

### production deployment
```bash
# build and start services
docker-compose up -d --build

# monitor logs
docker-compose logs -f

# scale services if needed
docker-compose up -d --scale api=2
```

### health monitoring
```bash
# check api health
curl http://64.23.227.83/v1/health

# check service status
docker-compose ps

# view service logs
docker-compose logs -f api
docker-compose logs -f wss
```

## examples

### complete trading bot integration
```javascript
// 1. track a base mint
const response = await fetch('http://64.23.227.83/api/v1/track-mint', {
    method: 'post',
    headers: { 'content-type': 'application/json' },
    body: json.stringify({
        base_mint: 'ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq'
    })
});

// 2. connect to websocket for real-time updates
const ws = new websocket('ws://64.23.227.83:8002/');
ws.send(json.stringify({
    type: 'subscribe',
    base_mint: 'ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq'
}));

// 3. get historical trades
const trades = await fetch('http://64.23.227.83/api/v1/trades/ecjw8jkesah9yfrzjjbty4otnzyjzatnsiewmh33t3tq?limit=100');
```

## troubleshooting

### common issues
1. **services not starting**: check docker logs with `docker-compose logs`
2. **api not responding**: verify nginx configuration and port mappings
3. **websocket connection failed**: check firewall settings for port 8002
4. **database connection issues**: verify postgresql is running and accessible

### logs
```bash
# view all logs
docker-compose logs

# view specific service logs
docker-compose logs api
docker-compose logs wss
docker-compose logs nginx
```