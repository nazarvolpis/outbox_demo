package domain

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNewOrder(t *testing.T) {
	t.Parallel()

	t.Run("returns error when article is invalid", func(t *testing.T) {
		t.Parallel()

		order, err := NewOrder(InvalidArticle())
		assert.Nil(t, order)
		assert.ErrorIs(t, err, ErrInvalidArticle)
	})

	t.Run("returns order when article is valid", func(t *testing.T) {
		t.Parallel()

		order, err := NewOrder(ValidArticle())
		assert.Equal(t, *order, Order{article: ValidArticle()})
		assert.NoError(t, err)
	})
}

func TestOrder_Article(t *testing.T) {
	t.Parallel()

	order := Order{article: ValidArticle()}
	assert.Equal(t, order.Article(), order.article)
}
