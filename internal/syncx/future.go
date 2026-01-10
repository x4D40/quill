package syncx

type Future[T any] struct {
	value T
	err   error
	ch    chan struct{}
}

func NewFuture[T any]() *Future[T] {
	return &Future[T]{
		ch: make(chan struct{}),
	}
}

func (f *Future[T]) Complete(value T, err error) {
	select {
	case <-f.ch:
		panic("future already completed")
	default:
		f.value = value
		f.err = err
		close(f.ch)
	}
}

func (f *Future[T]) Await() (T, error) {
	<-f.ch
	return f.value, f.err
}