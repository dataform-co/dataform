import { AuthClient, gaxios, GoogleAuth, Impersonated } from "google-auth-library";

import { dataform } from "df/protos/ts";

export const CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform";

/**
 * An AuthClient that delegates to a client resolved only when it's needed, e.g. Application Default
 * Credentials from `GoogleAuth.getClient()` (which caches the resolved client). This allows an
 * impersonated client to be created synchronously.
 */
export class DeferredAuthClient extends AuthClient {
  constructor(private readonly resolveClient: () => Promise<AuthClient>) {
    super();
  }

  public async getAccessToken(): Promise<{
    token?: string | null;
    res?: gaxios.GaxiosResponse | null;
  }> {
    return (await this.resolveClient()).getAccessToken();
  }

  public async getRequestHeaders(url?: string | URL): Promise<Headers> {
    return (await this.resolveClient()).getRequestHeaders(url);
  }

  public async request<T>(options: gaxios.GaxiosOptions): gaxios.GaxiosPromise<T> {
    return (await this.resolveClient()).request<T>(options);
  }
}

/** Creates a client that impersonates `targetPrincipal`, authenticating with `sourceClient`. */
export function createImpersonatedClient(
  targetPrincipal: string,
  sourceClient: AuthClient,
  extraScopes: readonly string[] = [],
): Impersonated {
  return new Impersonated({
    sourceClient,
    targetPrincipal,
    targetScopes: [CLOUD_PLATFORM_SCOPE, ...extraScopes],
  });
}

/**
 * Returns a client that impersonates `credentials.impersonateServiceAccount`, or undefined if it
 * isn't set. `sourceClient`, the service account key in `credentials.credentials`, or Application
 * Default Credentials if both are empty, is used as the source credentials.
 */
export function createAuthClient(
  credentials: dataform.IBigQuery,
  extraScopes: readonly string[] = [],
  sourceClient?: AuthClient,
): AuthClient | undefined {
  if (!credentials.impersonateServiceAccount) {
    return undefined;
  }
  if (!sourceClient) {
    const sourceAuth = new GoogleAuth({
      credentials: credentials.credentials && JSON.parse(credentials.credentials),
      scopes: [CLOUD_PLATFORM_SCOPE],
    });
    sourceClient = new DeferredAuthClient(() => sourceAuth.getClient());
  }
  return createImpersonatedClient(credentials.impersonateServiceAccount, sourceClient, extraScopes);
}

/**
 * Returns the authentication options for Google Cloud clients: uses `authClient` when impersonating
 * a service account, or parses the service account key JSON in `credentials.credentials` (falling
 * back to Application Default Credentials when empty).
 */
export function getGoogleAuthOptions(
  credentials: dataform.IBigQuery,
  authClient?: AuthClient,
): { authClient: AuthClient } | { credentials?: Record<string, unknown> } {
  return authClient
    ? { authClient }
    : { credentials: credentials.credentials && JSON.parse(credentials.credentials) };
}
