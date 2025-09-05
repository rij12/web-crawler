package main

import (
	"github.com/rij12/web-crawler/crawler"
	"log/slog"
	"os"
)

func main() {

	// TODO add LOG Levels from ENV
	base := slog.New(
		slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			Level: slog.LevelDebug,
		}),
	)

	idStr := os.Getenv("HOSTNAME")

	crawlerLog := base.With(
		slog.String("component", "crawler"),
		slog.String("pod", idStr),
	)

	c := crawler.NewCrawler(crawlerLog)
	c.Crawl("https://crawler-test.com/")

	kafkaService := crawler.NewKafkaService(crawlerLog)

	err := kafkaService.ConnectToProducer("crawler")
	if err != nil {
		crawlerLog.Error(err.Error())
		return
	}
	err = kafkaService.ConnectToConsumer()
	if err != nil {
		crawlerLog.Error(err.Error())
		return
	}

	// Channel consumes URLs and the crawler crawls them

	// Channel produces what the crawler finds

}
