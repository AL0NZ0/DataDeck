package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"strings"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

// A single connection owns each in-memory database. The client never supplies a file path.
func createDemo(name string) (*source, error) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &source{Info: info{ID: name, Name: name, Database: name, Kind: "sqlite", Demo: true}, db: db}
	if name == "shop_demo" {
		err = seedShop(db)
	} else {
		err = seedOps(db)
	}
	if err == nil {
		_, err = db.Exec("PRAGMA query_only=ON")
	}
	if err != nil {
		s.close()
		return nil, err
	}
	return s, nil
}

func seedShop(db *sql.DB) error {
	const schema = `
CREATE TABLE warehouses(id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE, city TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 1);
INSERT INTO warehouses VALUES(1,'WH01','杭州',1),(2,'WH02','上海',1);
CREATE TABLE inventory(warehouse_id INTEGER NOT NULL, product_id INTEGER NOT NULL, quantity INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT '在库', updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(warehouse_id, product_id));
CREATE INDEX idx_inventory_updated ON inventory(updated_at DESC);
CREATE INDEX idx_inventory_status ON inventory(status, quantity);
INSERT INTO inventory(warehouse_id,product_id,quantity) VALUES(1,1,35),(1,2,72),(2,2,80),(2,3,12);
CREATE TABLE customers(id INTEGER PRIMARY KEY, name TEXT, city TEXT, created_at DATETIME);
CREATE TABLE products(id INTEGER PRIMARY KEY, name TEXT, category TEXT, price DECIMAL);
CREATE INDEX idx_products_category ON products(category, price DESC);
CREATE TABLE orders(id INTEGER PRIMARY KEY, order_no TEXT UNIQUE, customer TEXT, product TEXT, amount DECIMAL, status TEXT, created_at DATETIME);
CREATE TABLE order_items(id INTEGER PRIMARY KEY, order_id INTEGER REFERENCES orders(id), product_id INTEGER REFERENCES products(id), quantity INTEGER, price DECIMAL);
CREATE TABLE payments(id INTEGER PRIMARY KEY, order_id INTEGER REFERENCES orders(id), amount DECIMAL, method TEXT, paid_at DATETIME);
CREATE TABLE refunds(id INTEGER PRIMARY KEY, order_id INTEGER REFERENCES orders(id), amount DECIMAL, reason TEXT);
CREATE TABLE shipments(id INTEGER PRIMARY KEY, order_id INTEGER REFERENCES orders(id), tracking_no TEXT, city TEXT);
CREATE TABLE users(id INTEGER PRIMARY KEY, username TEXT, role TEXT, enabled INTEGER);
INSERT INTO users VALUES (1,'admin','管理员',1),(2,'monitor','监控',1),(3,'finance','结算',1),(4,'support','客服',0);
CREATE VIEW daily_sales AS SELECT date(created_at) AS day,count(*) AS total,round(sum(amount),2) AS revenue FROM orders WHERE status IN ('已完成','已支付') GROUP BY 1;
CREATE VIEW top_products AS SELECT product, count(*) AS total,round(sum(amount),2) AS revenue FROM orders WHERE status IN ('已完成','已支付') GROUP BY 1 ORDER BY total DESC;`
	if _, err := db.Exec(schema); err != nil {
		return err
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	names := []string{"陈宇航", "林晓雨", "张伟", "王思远", "李若溪", "周子涵", "赵明轩", "刘嘉宁", "吴昊", "黄一诺", "许佳琪", "孙浩然", "唐小满", "方远", "苏晨", "杨安琪", "江月"}
	cities := []string{"杭州", "上海", "成都", "深圳", "厦门", "北京", "西安", "南京"}
	products := []string{"MacBook Pro 14″", "AirPods Pro 2", "iPad Air 11″", "Apple Watch S10", "iPhone 16 Pro", "Magic Keyboard", "Mac mini M4", "Studio Display", "Apple Pencil Pro", "HomePod mini", "MacBook Air 13″", "AirTag"}
	prices := []float64{12999, 1899, 4799, 2999, 7999, 899, 4499, 11499, 999, 749, 7999, 249}
	groups := []string{"电脑", "耳机", "平板", "手表", "手机", "配件", "电脑", "显示器", "配件", "音箱", "电脑", "配件"}
	states := []string{"已完成", "已支付", "待付款", "已完成", "已取消", "已支付", "已完成", "已退款", "待付款", "已完成", "已支付"}
	now := time.Now().Truncate(time.Second)
	for i, n := range names {
		if _, err = tx.Exec("INSERT INTO customers VALUES (?,?,?,?)", i+1, n, cities[i%len(cities)], now.AddDate(0, -i-1, 0).Format(time.DateTime)); err != nil {
			return err
		}
	}
	for i, p := range products {
		if _, err = tx.Exec("INSERT INTO products VALUES (?,?,?,?)", i+1, p, groups[i], prices[i]); err != nil {
			return err
		}
	}
	t := now
	for i := 0; i < 360; i++ {
		t = t.Add(-time.Duration(153+i*727%931) * time.Second)
		id := 10360 - i
		p := (i + i/12*5) % len(products)
		status := states[(i+i/11*3)%len(states)]
		price := prices[p]
		exec := func(stmt string, args ...any) {
			if err == nil {
				_, err = tx.Exec(stmt, args...)
			}
		}
		exec("INSERT INTO orders VALUES(?,?,?,?,?,?,?)", id, fmt.Sprintf("ORD%s%04d", t.Format("060102"), id%10000), names[i%len(names)], products[p], price, status, t.Format(time.DateTime))
		exec("INSERT INTO order_items VALUES(NULL,?,?,1,?)", id, p+1, price)
		if status != "已取消" && status != "待付款" {
			exec("INSERT INTO payments VALUES(NULL,?,?,?,?)", id, price, []string{"支付宝", "微信支付", "银行卡"}[i%3], t.Add(time.Minute).Format(time.DateTime))
		}
		if status == "已退款" {
			exec("INSERT INTO refunds VALUES(NULL,?,?,?)", id, price, "用户申请")
		}
		if status == "已完成" {
			exec("INSERT INTO shipments VALUES(NULL,?,?,?)", id, fmt.Sprintf("SF%010d", id), cities[i%len(names)%len(cities)])
		}
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}
func seedOps(db *sql.DB) error {
	_, err := db.Exec(`
CREATE TABLE services(id INTEGER PRIMARY KEY,name TEXT,team TEXT);
INSERT INTO services VALUES(1,'gateway','platform'),(2,'orders','trade'),(3,'payments','trade'),(4,'catalog','search');
CREATE TABLE request_logs(id INTEGER PRIMARY KEY, service TEXT, status_code INTEGER, latency_ms INTEGER, created_at DATETIME);
CREATE TABLE alerts(id INTEGER PRIMARY KEY, service TEXT, severity TEXT, message TEXT, created_at DATETIME);
WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<600)
INSERT INTO request_logs SELECT n, (SELECT name FROM services WHERE id=1+n%4),
CASE WHEN n%17=0 THEN 503 WHEN n%23=0 THEN 504 ELSE 200 END,
CASE WHEN n%17=0 THEN 1400 WHEN n%23=0 THEN 3000 ELSE n*137%200 END,datetime('now','localtime',printf('-%d seconds',(601-n)*30)) FROM seq;
INSERT INTO alerts SELECT NULL,service,'warning','上游响应超时',created_at FROM request_logs WHERE status_code=504;
CREATE VIEW service_summary AS SELECT service,count(*) AS requests,sum(status_code>=500) AS errors,round(avg(latency_ms),2) AS avg_ms FROM request_logs GROUP BY service;`)
	return err
}

// The console sees a read-only connection. Only a confirmed sync can use the writer.
func newSyncDemo(demos []*source) (*source, error) {
	dsn := "file:" + rand.Text() + "?mode=memory&cache=shared"
	writer, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, err
	}
	writer.SetMaxOpenConns(1)
	db, err := sql.Open("sqlite3", dsn+"&_query_only=1")
	if err != nil {
		writer.Close()
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &source{Info: info{ID: "sync_demo", Name: "sync_demo", Database: "sync_demo", Kind: "sqlite", Demo: true, SyncOnly: true}, db: db, writer: writer}
	for _, demo := range demos {
		tables, err := demo.schema(context.Background())
		if err != nil {
			s.close()
			return nil, err
		}
		for _, t := range tables {
			// Keep two missing tables for the preview and confirmation workflow.
			if t.View || t.Name == "inventory" || t.Name == "warehouses" {
				continue
			}
			var cols []string
			for _, f := range t.Fields {
				col := identifier("sqlite", f.Name) + " " + f.Type
				if f.Primary {
					col += " PRIMARY KEY"
				}
				cols = append(cols, col)
			}
			if _, err = writer.Exec("CREATE TABLE " + identifier("sqlite", t.Name) + " (" + strings.Join(cols, ",") + ")"); err != nil {
				s.close()
				return nil, err
			}
			// Equal row counts can still hide inserts, updates and deletes.
			if t.Name == "products" {
				if err := seedComparison(demo.db, writer); err != nil {
					s.close()
					return nil, err
				}
			}
		}
	}
	return s, nil
}

func seedComparison(origin, target *sql.DB) error {
	rows, err := origin.Query("SELECT id, name, category, price FROM products WHERE id <> 12")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, price int
		var name, category string
		if err := rows.Scan(&id, &name, &category, &price); err != nil {
			return err
		}
		if id == 2 {
			price += 100
		}
		if _, err := target.Exec("INSERT INTO products VALUES (?,?,?,?)", id, name, category, price); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	_, err = target.Exec("INSERT INTO products VALUES(99, '旧款充电器', '配件', 129)")
	return err
}
