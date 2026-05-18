# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project scope

- The actual application lives in `hm-dianping/`; the repository root is a wrapper directory.
- This is a single Spring Boot 2.3 / Java 8 monolith, not a multi-service repo.
- Core stack: Spring MVC, MyBatis-Plus, MySQL, Redis, RabbitMQ, Redisson, Caffeine, Sentinel, and Nacos.

## Common commands

Run these from `hm-dianping/` unless noted otherwise:

```bash
cd hm-dianping
mvn clean package
mvn test
mvn spring-boot:run
java -jar target/hm-dianping-0.0.1-SNAPSHOT.jar
```

Run a single test class or method:

```bash
cd hm-dianping
mvn -Dtest=HmDianPingApplicationTests test
mvn -Dtest=HmDianPingApplicationTests#testSave test
mvn -Dtest=RabbitMQTest#testError test
```

Useful data/bootstrap test utilities:

```bash
cd hm-dianping
mvn -Dtest=HmDianPingApplicationTests#LoadShopData test
mvn -Dtest=HmDianPingApplicationTests#testClearCache test
```

## Runtime dependencies

- Local Maven is required; there is no Maven wrapper.
- The app uses the main config in `hm-dianping/src/main/resources/application.yml` for both normal runs and tests.
- Required local services for most meaningful runs/tests:
  - MySQL on `127.0.0.1:3306`, schema `hmdp`
  - Redis on `127.0.0.1:6379`
  - RabbitMQ on `127.0.0.1:5672`, vhost `/hmdp`
- Sentinel/Nacos are configured in `application.yml`; they matter when working on rate limiting, but not every code change needs them running.
- `src/main/resources/db/hmdp.sql` contains the schema/data dump, but it does not create the `hmdp` database for you.

## Architecture overview

### Application shape

- Main entrypoint: `hm-dianping/src/main/java/com/hmdp/HmDianPingApplication.java`
- Package layout is conventional:
  - `controller`: HTTP endpoints
  - `service` / `service.impl`: business logic
  - `mapper`: MyBatis-Plus persistence
  - `config`: Spring configuration for MVC, RabbitMQ, Redisson, Caffeine, thread pools
  - `utils`: shared infrastructure helpers such as token handling, cache helpers, Redis ID generation, and ThreadLocal user context
  - `mq`: message consumers and cache-broadcast scaffolding

### Request and auth flow

- `MvcConfig` installs two interceptors in order:
  1. `RefreshZTokenInterceptor` loads the user from Redis by `authorization` token, stores it in `UserHolder`, and refreshes TTL.
  2. `LoginInterceptor` blocks protected routes if `UserHolder` is empty.
- Many services assume `UserHolder.getUser()` is already populated, so preserve this flow when adding endpoints.

### Redis is a primary data store, not just a cache

Redis is used for much more than shop caching:

- login tokens and SMS codes
- phone/IP rate limiting for verification-code requests
- blog likes (`ZSET`)
- follow relationships mirrored as Redis sets
- inbox/feed fanout for followed blogs (`ZSET` with scroll pagination)
- shop GEO queries
- sign-in bitmaps
- distributed ID generation
- seckill admission control via Lua

When changing behavior, treat Redis structures as part of the domain model rather than an optional optimization.

### Shop query path

`ShopServiceImpl` is the most cache-heavy service:

- shop reads use a two-level cache: local Caffeine cache plus Redis
- Redis entries use logical expiration rather than simple TTL-only reads
- stale data can be returned while a background thread rebuilds cache entries
- background rebuilds use the dedicated `cacheRebuildExecutor` bean
- nearby shop lookup relies on Redis GEO data

There is a generic `CacheClient`, but the active shop read path contains extra local-cache and rebuild logic that bypasses the generic helper.

### Social/blog flow

`BlogServiceImpl` and `FollowServiceImpl` implement a Redis-backed social graph:

- likes are stored in Redis sorted sets
- follows are persisted in MySQL and mirrored into Redis sets
- posting a blog fans out the blog ID into each follower's inbox sorted set
- follower feeds are read with scroll pagination (`max` + `offset`), not simple page numbers

### Voucher / seckill flow

The seckill path is split between Redis and RabbitMQ:

1. `VoucherOrderServiceImpl.seckillVoucher()` runs `seckill.lua` to atomically check stock and one-user-one-order in Redis.
2. On success, Java generates an order ID with `RedisIdWorker`.
3. A `SeckillOrderMessage` is sent to RabbitMQ.
4. `SeckillOrderConsumer` consumes the message and calls `createVoucherOrder()` to decrement DB stock and persist the order transactionally.

Important implications:

- Redis admission control and MQ publish are not a single atomic transaction.
- Consumer-side idempotency matters; the code relies on order ID uniqueness and duplicate checks before insert.
- RabbitMQ is configured with retry plus an error exchange/queue for failed consumers.

### Caching and invalidation status

- The repo contains commented-out cache invalidation/broadcast code (`CacheInvalidationConsumer`, `LocalCacheListener`) plus an empty `canal/CanalClient`.
- Current behavior is therefore mostly logical-expire + rebuild based.
- Be careful when modifying shop updates: the codebase shows intent for active invalidation, but that path is not currently live.

### File uploads

- `UploadController` stores images in an absolute Windows path under Nginx, not inside the repository.
- Do not assume uploads are repo-local or portable across machines without adjusting `SystemConstants.IMAGE_UPLOAD_DIR`.

## Test and repo caveats

- Tests are integration-style `@SpringBootTest` tests, not isolated unit tests.
- Running `mvn test` will use the real local infrastructure from `application.yml`.
- `RabbitMQTest#testPageOut` sends 1,000,000 messages to the seckill queue; do not run it casually.
- `UserGenerate#bulkLogin` writes `src/main/resources/tokens.txt` and populates Redis login state for many users.
- Some wiring uses concrete `*ServiceImpl` classes directly instead of interfaces, so refactors should check for implementation-type injections before changing signatures.
