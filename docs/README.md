# OmniStore

```
cd deploy
docker compose up -d                          # infrastruktura
docker compose --profile apps up -d --build   # całość
```
Użytkownicy testowi: customer/customer, admin/admin.
Porty: UI 4200, gateway 8082, Kafka UI 8080, Keycloak 8180.
