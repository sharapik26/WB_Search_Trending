package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"os"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
)

// SearchEvent mirrors the consumer's expected payload.
type SearchEvent struct {
	Query     string `json:"query"`
	Timestamp int64  `json:"timestamp"`
	UserID    string `json:"user_id"`
	Platform  string `json:"platform"`
}

// Категории товаров с реалистичными запросами и весами популярности.
// Вес определяет базовую вероятность появления категории.
type queryCategory struct {
	queries []string
	weight  float64
}

var categories = []queryCategory{
	// Электроника — самая популярная категория
	{weight: 25, queries: []string{
		"iphone 16 pro max", "iphone 16", "iphone 15",
		"samsung galaxy s25", "samsung galaxy a55",
		"наушники airpods pro", "наушники беспроводные",
		"ноутбук для работы", "ноутбук игровой",
		"планшет samsung", "ipad air",
		"power bank 20000", "зарядка type-c",
		"bluetooth колонка jbl", "телевизор 55 дюймов",
		"умные часы", "фитнес браслет xiaomi",
		"робот пылесос", "видеокарта rtx 4070",
	}},
	// Одежда и обувь
	{weight: 20, queries: []string{
		"кроссовки nike", "кроссовки adidas", "кроссовки new balance",
		"платье летнее", "платье вечернее",
		"джинсы женские", "джинсы мужские",
		"футболка оверсайз", "футболка мужская",
		"куртка зимняя мужская", "пуховик женский",
		"кеды converse", "кеды vans",
		"костюм спортивный", "худи мужское",
		"юбка миди", "шорты мужские",
	}},
	// Аксессуары и сумки
	{weight: 12, queries: []string{
		"сумка женская кожаная", "рюкзак городской",
		"рюкзак школьный", "чемодан на колесах",
		"кошелек мужской", "очки солнцезащитные",
		"часы мужские casio", "часы женские",
		"ремень кожаный", "шапка зимняя",
		"перчатки кожаные", "зонт автомат",
	}},
	// Дом и быт
	{weight: 10, queries: []string{
		"постельное белье", "полотенца банные",
		"подушка ортопедическая", "матрас 160х200",
		"шторы в спальню", "ковер в гостиную",
		"набор кастрюль", "сковорода антипригарная",
		"кофемашина", "чайник электрический",
		"блендер погружной", "мультиварка",
	}},
	// Красота и здоровье
	{weight: 10, queries: []string{
		"крем для лица", "шампунь для волос",
		"парфюм женский", "парфюм мужской",
		"набор косметики", "тушь для ресниц",
		"фен dyson", "утюжок для волос",
		"витамины д3", "протеин для спорта",
		"массажер для шеи", "электрическая зубная щетка",
	}},
	// Детские товары
	{weight: 8, queries: []string{
		"конструктор lego", "игрушки для детей",
		"коляска прогулочная", "подгузники",
		"детская одежда", "самокат детский",
		"рюкзак школьный первоклассник", "канцелярия для школы",
	}},
	// Товары для животных
	{weight: 5, queries: []string{
		"корм для кошек", "корм для собак",
		"наполнитель для кошачьего туалета",
		"ошейник для собаки", "игрушка для кота",
		"лежанка для кошки",
	}},
	// Книги и хобби
	{weight: 5, queries: []string{
		"книга программирование", "книга фантастика",
		"настольная игра", "пазл 1000 деталей",
		"набор для рисования", "гитара акустическая",
	}},
	// Сезонные/трендовые (меняются со временем)
	{weight: 5, queries: []string{
		"купальник", "солнцезащитный крем",
		"надувной бассейн", "гамак",
		"термос", "дождевик",
		"велосипед горный", "ролики взрослые",
	}},
}

var platforms = []string{"web", "web", "web", "ios", "ios", "android"} // web чаще

func main() {
	natsURL := getEnv("NATS_URL", "nats://localhost:4222")
	subject := getEnv("NATS_SUBJECT", "search.queries")
	baseRate, _ := strconv.Atoi(getEnv("RATE", "500"))
	durationStr := getEnv("DURATION", "0s")
	duration, _ := time.ParseDuration(durationStr)
	infinite := duration == 0

	if infinite {
		log.Printf("Load generator: base_rate=%d/s, duration=infinite, nats=%s", baseRate, natsURL)
	} else {
		log.Printf("Load generator: base_rate=%d/s, duration=%v, nats=%s", baseRate, duration, natsURL)
	}

	nc, err := nats.Connect(natsURL,
		nats.ReconnectWait(2*time.Second),
		nats.MaxReconnects(10),
	)
	if err != nil {
		log.Fatalf("Failed to connect to NATS: %v", err)
	}
	defer nc.Close()

	// Precompute cumulative weights for category selection
	totalWeight := 0.0
	for _, c := range categories {
		totalWeight += c.weight
	}
	cumWeights := make([]float64, len(categories))
	cum := 0.0
	for i, c := range categories {
		cum += c.weight / totalWeight
		cumWeights[i] = cum
	}

	// Simulate a pool of ~2000 "active users" who search repeatedly
	type user struct {
		id             string
		platform       string
		favoriteCategory int // each user tends to search in 1-2 categories
	}
	users := make([]user, 2000)
	for i := range users {
		users[i] = user{
			id:               fmt.Sprintf("usr_%06x", rand.Intn(0xFFFFFF)),
			platform:         platforms[rand.Intn(len(platforms))],
			favoriteCategory: rand.Intn(len(categories)),
		}
	}

	startTime := time.Now()
	count := 0

	// Trending boost: periodically one query becomes "viral"
	var viralQuery string
	var viralUntil time.Time
	nextViralAt := time.Now().Add(time.Duration(15+rand.Intn(30)) * time.Second)

	for {
		// Check duration limit
		if !infinite && time.Since(startTime) >= duration {
			log.Printf("Load generation complete. Sent %d messages.", count)
			return
		}

		// Dynamic rate: simulate load fluctuation (±30%)
		elapsed := time.Since(startTime).Seconds()
		fluctuation := 1.0 + 0.3*math.Sin(elapsed/10.0) // slow wave
		burst := 1.0
		if rand.Float64() < 0.02 { // 2% chance of micro-burst
			burst = 2.0 + rand.Float64()*3.0
		}
		currentRate := float64(baseRate) * fluctuation * burst

		// Viral event management
		now := time.Now()
		if now.After(nextViralAt) && now.After(viralUntil) {
			// Pick a random query to go viral
			catIdx := rand.Intn(len(categories))
			qIdx := rand.Intn(len(categories[catIdx].queries))
			viralQuery = categories[catIdx].queries[qIdx]
			viralUntil = now.Add(time.Duration(10+rand.Intn(20)) * time.Second)
			nextViralAt = viralUntil.Add(time.Duration(20+rand.Intn(40)) * time.Second)
			log.Printf("🔥 Viral trend: %q for %v", viralQuery, viralUntil.Sub(now).Round(time.Second))
		}

		// Send a batch based on current rate
		sleepDuration := time.Second / time.Duration(currentRate)
		time.Sleep(sleepDuration)

		// Pick a user
		u := users[rand.Intn(len(users))]

		// Pick a query: 70% from user's favorite category, 30% random
		var query string
		if now.Before(viralUntil) && rand.Float64() < 0.3 {
			// 30% chance to search the viral query
			query = viralQuery
		} else if rand.Float64() < 0.7 {
			// User's favorite category
			cat := categories[u.favoriteCategory]
			query = cat.queries[rand.Intn(len(cat.queries))]
		} else {
			// Random category (weighted)
			r := rand.Float64()
			catIdx := 0
			for i, cw := range cumWeights {
				if r <= cw {
					catIdx = i
					break
				}
			}
			cat := categories[catIdx]
			query = cat.queries[rand.Intn(len(cat.queries))]
		}

		// Occasionally add typos or variations (5% of the time)
		if rand.Float64() < 0.05 {
			query = addVariation(query)
		}

		event := SearchEvent{
			Query:     query,
			Timestamp: now.UnixMilli(),
			UserID:    u.id,
			Platform:  u.platform,
		}

		data, _ := json.Marshal(event)
		if err := nc.Publish(subject, data); err != nil {
			log.Printf("Publish error: %v", err)
			continue
		}
		count++

		if count%5000 == 0 {
			log.Printf("Sent %d messages (rate: %.0f/s)", count, currentRate)
		}
	}
}

// addVariation slightly modifies a query to simulate typos and reformulations
func addVariation(query string) string {
	variations := []func(string) string{
		// Add "купить" prefix
		func(q string) string { return "купить " + q },
		// Add "цена" suffix
		func(q string) string { return q + " цена" },
		// Add "отзывы" suffix
		func(q string) string { return q + " отзывы" },
		// Add "недорого"
		func(q string) string { return q + " недорого" },
		// Add "москва"
		func(q string) string { return q + " москва" },
	}
	fn := variations[rand.Intn(len(variations))]
	return fn(query)
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
