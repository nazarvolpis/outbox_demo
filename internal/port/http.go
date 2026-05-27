package port

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/nazarvolpis/outbox_demo/internal/application"
)

func RegisterOrderRoutes(router *gin.Engine, service *application.OrderService) {
	orderHttp := newOrderHttp(service)

	router.POST("/order", orderHttp.createOrder)
	router.POST("/test-orders", orderHttp.createTestOrders)
}

type orderHttp struct {
	service *application.OrderService
}

func newOrderHttp(service *application.OrderService) *orderHttp {
	return &orderHttp{service}
}

func (o *orderHttp) createOrder(c *gin.Context) {
	var order struct {
		Article string `json:"article"`
	}

	err := c.ShouldBindJSON(&order)
	if err != nil {
		c.AbortWithStatusJSON(http.StatusUnprocessableEntity, map[string]string{
			"error": err.Error(),
		})
		return
	}

	err = o.service.Craete(c.Request.Context(), order.Article)
	if err != nil {
		if errors.Is(err, application.ErrInvalidArticle) {
			c.AbortWithStatusJSON(http.StatusBadRequest, map[string]string{
				"error": err.Error(),
			})
		} else {
			c.AbortWithStatusJSON(http.StatusInternalServerError, map[string]string{
				"message": "internal server error, please try again later" + err.Error(),
			})
		}
		return
	}

	c.Status(http.StatusCreated)
}

func (o *orderHttp) createTestOrders(c *gin.Context) {
	articles := []string{
		"Premium Wireless Headphones",
		"Ergonomic Office Chair XL",
		"UltraWide Gaming Monitor 34\"",
		"Mechanical Keyboard Blue Switches",
		"Stainless Steel Water Bottle",
		"Leather Minimalist Wallet",
		"Smart Fitness Watch v2",
		"Noise Cancelling Earbuds",
		"4K Action Camera Waterproof",
		"Portable Power Bank 20000mAh",
		"Bonsai Tree Starter Kit",
		"Organic Dark Roast Coffee Beans",
		"Ceramic Succulent Pots (Set of 3)",
		"Bamboo Cutting Board Set",
		"Electric Protein Shaker Bottle",
		"Vintage Denim Jacket",
		"Running Shoes CloudFoam",
		"Travel Backpack Water Resistant",
		"LED Desk Lamp with Qi Charger",
		"External SSD 1TB USB-C",
	}

	for _, article := range articles {
		err := o.service.Craete(c.Request.Context(), article)
		if err != nil {
			if errors.Is(err, application.ErrInvalidArticle) {
				c.AbortWithStatusJSON(http.StatusBadRequest, map[string]string{
					"error": err.Error(),
				})
			} else {
				c.AbortWithStatusJSON(http.StatusInternalServerError, map[string]string{
					"message": "internal server error, please try again later" + err.Error(),
				})
			}
			return
		}
	}

	c.Status(http.StatusCreated)
}
