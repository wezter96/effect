import type { StartedMySqlContainer } from "@testcontainers/mysql"

export const readMysqlServerKey = async (container: StartedMySqlContainer): Promise<string> => {
  const serverKey = await container.exec(["cat", "/var/lib/mysql/public_key.pem"])
  if (serverKey.exitCode !== 0) throw new Error("Could not read the test MySQL server's public key")
  return serverKey.output
}

export const mysqlContainerUrl = (
  container: StartedMySqlContainer,
  serverPublicKey: string | undefined,
  root = false
): string => {
  const uri = container.getConnectionUri(root)
  if (serverPublicKey === undefined) return uri
  const url = new URL(uri)
  url.searchParams.set("serverPublicKey", serverPublicKey)
  return url.toString()
}
