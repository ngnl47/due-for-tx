package node

// MiddlewareHandler is the middleware handler.
type MiddlewareHandler func(middleware *Middleware, ctx Context)

// Middleware is a middleware.
//
// It is used to intercept and process messages uniformly before and after the route handlers run.
type Middleware struct {
	owner        *contextOwner
	index        int
	middlewares  []MiddlewareHandler
	routeHandler RouteHandler
}

// Next runs the next middleware.
func (m *Middleware) Next(ctx Context) {
	m.Skip(ctx, 1)
}

// Skip skips the given number of middlewares.
//
// It runs the following middlewares in order and, once they are exhausted, runs the final route
// handler.
func (m *Middleware) Skip(ctx Context, skip int) {
	if m.index >= len(m.middlewares) {
		return
	}

	// 同一条链共享持有记录，只有最内层未转交的阶段执行收尾。
	defer m.owner.finish()

	m.index += skip

	if m.index >= len(m.middlewares) {
		safeCallContextHandler(m.routeHandler, ctx)
	} else {
		safeCallMiddlewareHandler(m.middlewares[m.index], m, ctx)
	}
}
