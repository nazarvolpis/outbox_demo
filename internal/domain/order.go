package domain

import "errors"

var (
	//errors
	ErrInvalidArticle = errors.New("invalid_article")
)

type Order struct {
	id      string
	article string
}

func (o Order) Article() string {
	return o.article
}

// Note: id is nil (is assigned by storage)
func NewOrder(article string) (*Order, error) {
	if article == "" {
		return nil, ErrInvalidArticle
	}

	return &Order{
		article: article,
	}, nil
}
