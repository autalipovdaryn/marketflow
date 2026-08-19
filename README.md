# marketflow

```golang
if err != nil {
    exgErr := ExchangeError{
	ExchangeName: exchange.Name(),
    Err:          err,
    }
    select {
    case m.errCh <- exgErr:
    case <-ctx.Done():
    return
    }
}
```