class SecretManager:

    def __init__(self, dbutils, scope):
        self.dbutils = dbutils
        self.scope = scope

    def get_secret(self, key):
        return self.dbutils.secrets.get(
            scope=self.scope,
            key=key
        )

    def get_secrets(self, keys):
        return {
            key: self.get_secret(key)
            for key in keys
        }