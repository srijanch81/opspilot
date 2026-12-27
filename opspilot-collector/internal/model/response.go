package model

type Response struct {
	Body       string `json:"body"`
	StatusCode int    `json:"statusCode"`
	Status     string `json:"status"`
}

type EventResponse struct {
	Accepted int               `json:"accepted"`
	Rejected int               `json:"rejected"`
	Result   []EventIdResponse `json:"results"`
}

type EventIdResponse struct {
	EventID string        `json:"event_id"`
	Status  string        `json:"status"`
	Error   ErrorResponse `json:"error,omitzero"`
}

type ErrorResponse struct {
	Code    string `json:"code"`
	Field   string `json:"field"`
	Message string `json:"message"`
}
