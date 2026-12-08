# Проект 9-го спринта

- **DDS** читает обогащённые заказы из `stg-service-orders`, заполняет слой `dds` в PostgreSQL и отправляет данные в `dds-service-orders`. Повторная доставка сообщения не дублирует записи.
- **CDM** читает `dds-service-orders` и обновляет витрины `cdm.user_product_counters` и `cdm.user_category_counters`. Каждый закрытый заказ учитывается один раз для каждого блюда и каждой категории.

## Container Registry

[Реестр sprint9 в Yandex Cloud](https://console.yandex.cloud/folders/b1gft1e9hdshh5hrfri7/dashboard)

- DDS — `cr.yandex/crp6uhs8fue78m1c8q11/sprint9-dds:1.0.0`
- CDM — `cr.yandex/crp6uhs8fue78m1c8q11/sprint9-cdm:1.0.0`

## Проверка

`kubectl` подтвердил статус `1/1 Ready` у DDS и CDM в Kubernetes K3s на Yandex Cloud. На трёх тестовых заказах в PostgreSQL появились три записи в DDS. В CDM учтены два закрытых заказа. Счётчики блюд — 2 и 1, счётчик категории — 2. Повторная доставка и отменённый заказ счётчики не увеличили.
