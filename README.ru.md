<p align="center">
  <img src="art/gopher.webp" width="184" height="184" alt="Гофер двигает ползунки настроек">
</p>

<h1 align="center">Simple Settings для Go</h1>

<p align="center"><a href="README.md">English</a> · <a href="integration/example/main.go">Пример с магазином</a></p>

В пекарне закончился хлеб. Как остановить прием заказов, пока пекут следующую партию?
Заведем в базе флаг. Включать и выключать его можно из админки без перезапуска магазина.

## Как попробовать

Понадобятся Go 1.27 и драйвер вашей базы. Подойдут PostgreSQL, MySQL 8 и SQLite.
Если хотите сразу запустить пример, выполните `make example` в корне репозитория.

```sh
go get github.com/TimurTurdyev/simple-settings-go
```

Импортируем пакет как `settings "github.com/TimurTurdyev/simple-settings-go"`.
При запуске передаем в `New` открытый пул `*sql.DB`. Таблицу можно создать при миграции.

```go
store, err := settings.New(db, settings.Postgres)
if err != nil {
    return err
}
if err := store.CreateTable(ctx); err != nil {
    return err
}
```

## Выключаем прием заказов

```go
open := settings.Key[bool]{
    Group: "shop", Name: "open",
    Default: func() bool { return true },
}

v, err := open.Load(ctx, store)
if err != nil {
    return err
}
return store.Apply(ctx, open.Set(v.Version, false))
```

В форме сохраняем версию на момент открытия. Если за это время кто-то уже успел поменять
флаг, получим `settings.ErrConflict`. Правка названия магазина нам не помешает.
У каждого ключа своя версия.

Хлеб готов. Читаем актуальную версию и вызываем `store.Apply(ctx, open.Reset(v.Version))`.
Флаг снова берется из `Default`. После сброса версия растет, поэтому старая вкладка
не сможет случайно закрыть магазин.

## Если настроек много

Соберите поля в `store.LoadMany(ctx, title.Into(&name), open.Into(&state))`.
Десять полей можно прочитать одним запросом. Для записи передайте все изменения
в один `Apply`. Если хоть одно поле устарело, вся пачка откатится.

Чтобы хранить настройки между запросами, передайте в `New` третий аргумент.

```go
settings.WithCache(settings.CacheOptions{
    MaxBytes: 8 << 20,
    TTL:      5 * time.Minute,
    MaxIdle:  time.Minute,
})
```

Кеш общий для обработчиков, которым передали один `Store`. Если магазин и админка
работают в разных процессах, магазин может видеть старый флаг до истечения `TTL`.
Для немедленного обновления вызовите `store.Invalidate("shop")` в магазине
или читайте флаг без кеша.

[Подробнее о кеше](README.md#cache-limits) · [Структуры](README.md#structs) · [Тесты](README.md#tests)

## Лицензия и иллюстрация

Код распространяется под лицензией [Apache-2.0](LICENSE). Сведения об авторах в [NOTICE](NOTICE).

Гофер с ползунками нарисован по мотивам [Go Gopher](https://go.dev/brand) Рене Френч
([CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)).
