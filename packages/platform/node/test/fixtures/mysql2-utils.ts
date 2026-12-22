import { MysqlClient } from "@effect/sql-mysql2"
import type { StartedMySqlContainer } from "@testcontainers/mysql"
import { MySqlContainer } from "@testcontainers/mysql"
import { Clock, Context, Data, Effect, Layer, Redacted, String } from "effect"
import { SqlClient } from "effect/sql"
import { mysqlContainerUrl, readMysqlServerKey } from "../../../../sql/mysql2/test/containerConnection.ts"

export class ContainerError extends Data.TaggedError("ContainerError")<{
  cause: unknown
}> {}

let databases = 0

interface RunningMysql {
  readonly container: StartedMySqlContainer
  readonly serverPublicKey?: string
}

const runAdmin = ({ container, serverPublicKey }: RunningMysql, statements: ReadonlyArray<string>) =>
  SqlClient.SqlClient.use((sql) => Effect.forEach(statements, (statement) => sql.unsafe(statement), { discard: true }))
    .pipe(
      Effect.provide(MysqlClient.layer({ url: Redacted.make(mysqlContainerUrl(container, serverPublicKey, true)) })),
      Effect.timeout("10 seconds"),
      Effect.orDie,
      Effect.provideService(Clock.Clock, Clock.Clock.defaultValue())
    )

const clientLayer = ({ container, serverPublicKey }: RunningMysql, database: string) =>
  MysqlClient.layer({
    host: container.getHost(),
    port: container.getPort(),
    database,
    username: container.getUsername(),
    password: Redacted.make(container.getUserPassword()),
    poolConfig: serverPublicKey === undefined ? undefined : { serverPublicKey }
  })

const makeMysqlContainer = () =>
  new MySqlContainer("mysql:lts")
    // lets the non-root test user create the triggers some tests use to pause statements
    .withCommand([
      "--log-bin-trust-function-creators=1",
      "--innodb-flush-log-at-trx-commit=0",
      "--sync-binlog=0"
    ])
    .withHealthCheck({
      test: [
        "CMD-SHELL",
        "MYSQL_PWD=\"$MYSQL_ROOT_PASSWORD\" mysqladmin ping --protocol TCP --host 127.0.0.1 --user root --silent"
      ],
      interval: 250,
      timeout: 1000,
      retries: 1000
    })

export class MysqlContainer extends Context.Service<
  MysqlContainer,
  RunningMysql
>()("test/MysqlContainer") {
  static readonly layer = Layer.effect(this)(
    Effect.acquireRelease(
      Effect.tryPromise({
        try: () => makeMysqlContainer().start(),
        catch: (cause) => new ContainerError({ cause })
      }),
      (container) => Effect.promise(() => container.stop())
    ).pipe(Effect.flatMap((container) =>
      Effect.tryPromise({
        try: async () => ({ container, serverPublicKey: await readMysqlServerKey(container) }),
        catch: (cause) => new ContainerError({ cause })
      })
    ))
  )

  static client = Layer.unwrap(
    Effect.gen(function*() {
      const { container, serverPublicKey } = yield* MysqlContainer
      return MysqlClient.layer({
        url: Redacted.make(mysqlContainerUrl(container, serverPublicKey))
      })
    })
  )

  static clientForDatabase = (database: string) =>
    Layer.unwrap(
      Effect.gen(function*() {
        return clientLayer(yield* MysqlContainer, database)
      })
    )

  /** Client for a fresh database on the shared container, dropped on close. */
  static layerClientDatabase = Layer.unwrap(
    Effect.gen(function*() {
      const mysql = yield* MysqlContainer
      const database = `test_${++databases}`
      const user = `'${mysql.container.getUsername()}'@'%'`
      yield* Effect.acquireRelease(
        runAdmin(mysql, [
          `CREATE DATABASE ${database}`,
          `GRANT ALL ON \`${database}\`.* TO ${user}`
        ]),
        () => runAdmin(mysql, [`DROP DATABASE IF EXISTS ${database}`])
      )
      return clientLayer(mysql, database)
    })
  )

  static layerClient = this.client.pipe(Layer.provide(this.layer))

  static layerClientWithTransforms = Layer.unwrap(
    Effect.gen(function*() {
      const { container, serverPublicKey } = yield* MysqlContainer
      return MysqlClient.layer({
        url: Redacted.make(mysqlContainerUrl(container, serverPublicKey)),
        transformQueryNames: String.camelToSnake,
        transformResultNames: String.snakeToCamel
      })
    })
  ).pipe(Layer.provide(this.layer))

  static layerVitest = Layer.effect(
    this,
    Effect.acquireRelease(
      Effect.tryPromise({
        try: () =>
          new MySqlContainer("vitess/vttestserver:mysql80").withEnvironment({
            KEYSPACES: "test,unsharded",
            NUM_SHARDS: "1,1",
            MYSQL_BIND_HOST: "0.0.0.0",
            PORT: "3303"
          }).start(),
        catch: (cause) => new ContainerError({ cause })
      }),
      (container) => Effect.promise(() => container.stop())
    ).pipe(Effect.map((container) => ({ container })))
  )

  static layerClientVitess = this.client.pipe(Layer.provide(this.layerVitest))
}
