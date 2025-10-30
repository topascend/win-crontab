package main

import (
	"encoding/json"
	"fmt"
	"io/ioutil"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/robfig/cron/v3"
	"golang.org/x/sys/windows/svc"
)

// CronJob 定时任务结构体
type CronJob struct {
	Cron string `json:"cron"` // cron表达式
	Cmd  string `json:"cmd"`  // 执行命令
	Mark string `json:"mark"` // 任务标识
}

// ConfigWatcher 配置文件监控器
type ConfigWatcher struct {
	ticker      *time.Ticker
	quit        chan struct{}
	lastModTime time.Time
}

var (
	cronJobs      []CronJob
	cronMgr       *cron.Cron
	logFile       *os.File
	logMu         sync.Mutex
	configWatcher *ConfigWatcher
)

func main() {
	// 检查是否以服务方式运行
	isService, err := svc.IsWindowsService()
	if err != nil {
		log.Fatalf("无法确定是否以服务方式运行: %v", err)
	}

	if isService {
		// 以服务方式运行
		runService()
	} else {
		// 以普通程序方式运行
		runInteractive()
	}
}

// runInteractive 以交互模式运行
func runInteractive() {
	// 初始化日志
	initLog()

	// 记录程序启动
	logPrintf("定时任务执行程序启动 (交互模式)")

	// 加载配置文件
	if err := loadConfig(); err != nil {
		logPrintf("加载配置文件失败: %v", err)
		os.Exit(1)
	}

	// 初始化定时任务管理器
	cronMgr = cron.New(cron.WithSeconds())

	// 注册所有定时任务
	if err := registerCronJobs(); err != nil {
		logPrintf("注册定时任务失败: %v", err)
		os.Exit(1)
	}

	// 启动定时任务管理器
	cronMgr.Start()
	logPrintf("定时任务管理器已启动，共加载 %d 个任务", len(cronJobs))

	// 初始化配置文件监控
	initConfigWatcher()

	// 等待中断信号
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	// 停止配置文件监控
	stopConfigWatcher()

	// 停止定时任务管理器
	logPrintf("正在停止定时任务管理器...")
	cronMgr.Stop()
	logPrintf("定时任务执行程序已退出")
}

// runService 以服务模式运行
func runService() {
	// 服务名称
	const svcName = "GoCronService"

	// 运行服务
	if err := svc.Run(svcName, &service{}); err != nil {
		log.Fatalf("服务运行失败: %v", err)
	}
}

// initLog 初始化日志
func initLog() {
	var err error
	file := "cron-" + time.Now().Format(time.DateOnly) + ".log"
	logFile, err = os.OpenFile(file, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		log.Fatalf("无法创建日志文件: %v", err)
	}

	// 设置日志输出到文件和控制台
	log.SetOutput(logFile)
}

// logPrintf 自定义日志打印函数
func logPrintf(format string, v ...interface{}) {
	logMu.Lock()
	defer logMu.Unlock()

	timestamp := time.Now().Format("2006-01-02 15:04:05")
	msg := fmt.Sprintf("[%s] %s\n", timestamp, fmt.Sprintf(format, v...))

	// 输出到文件
	fmt.Fprintf(logFile, msg)

	// 输出到控制台
	fmt.Printf(msg)
}

// loadConfig 加载配置文件
func loadConfig() error {
	data, err := ioutil.ReadFile("cron.json")
	if err != nil {
		return fmt.Errorf("读取配置文件失败: %v", err)
	}

	if err := json.Unmarshal(data, &cronJobs); err != nil {
		return fmt.Errorf("解析配置文件失败: %v", err)
	}

	logPrintf("成功加载配置文件，共找到 %d 个任务", len(cronJobs))
	return nil
}

// registerCronJobs 注册所有定时任务
func registerCronJobs() error {
	for _, job := range cronJobs {
		// 创建任务副本以避免闭包问题
		jobCopy := job

		// 添加定时任务
		_, err := cronMgr.AddFunc(job.Cron, func() {
			executeJob(jobCopy)
		})

		if err != nil {
			return fmt.Errorf("注册任务 '%s' 失败: %v", job.Mark, err)
		}

		logPrintf("成功注册任务: %s (%s)", job.Mark, job.Cron)
	}

	return nil
}

// service 服务结构体
type service struct{}

// Execute 实现服务接口
func (s *service) Execute(args []string, r <-chan svc.ChangeRequest, changes chan<- svc.Status) (ssec bool, errno uint32) {
	changes <- svc.Status{State: svc.StartPending}

	// 初始化日志
	initLog()

	// 记录服务启动
	logPrintf("定时任务服务启动")

	// 加载配置文件
	if err := loadConfig(); err != nil {
		logPrintf("加载配置文件失败: %v", err)
		return false, 1
	}

	// 初始化定时任务管理器
	cronMgr = cron.New(cron.WithSeconds())

	// 注册所有定时任务
	if err := registerCronJobs(); err != nil {
		logPrintf("注册定时任务失败: %v", err)
		return false, 1
	}

	// 启动定时任务管理器
	cronMgr.Start()
	logPrintf("定时任务管理器已启动，共加载 %d 个任务", len(cronJobs))

	// 初始化配置文件监控
	initConfigWatcher()

	changes <- svc.Status{State: svc.Running, Accepts: svc.AcceptStop | svc.AcceptShutdown}

loop:
	for {
		select {
		case c := <-r:
			switch c.Cmd {
			case svc.Interrogate:
				changes <- c.CurrentStatus
			case svc.Stop, svc.Shutdown:
				break loop
			default:
				logPrintf("unexpected control request #%d", c)
			}
		}
	}

	changes <- svc.Status{State: svc.StopPending}

	// 停止配置文件监控
	stopConfigWatcher()

	// 停止定时任务管理器
	logPrintf("正在停止定时任务管理器...")
	cronMgr.Stop()
	logPrintf("定时任务服务已停止")

	return false, 0
}

// initConfigWatcher 初始化配置文件监控器
func initConfigWatcher() {
	configWatcher = &ConfigWatcher{
		ticker: time.NewTicker(5 * time.Second), // 每5秒检查一次
		quit:   make(chan struct{}),
	}

	// 获取初始修改时间
	if info, err := os.Stat("cron.json"); err == nil {
		configWatcher.lastModTime = info.ModTime()
	}

	go configWatcher.watch()
	logPrintf("配置文件监控器已启动")
}

// stopConfigWatcher 停止配置文件监控器
func stopConfigWatcher() {
	if configWatcher != nil {
		configWatcher.ticker.Stop()
		close(configWatcher.quit)
		logPrintf("配置文件监控器已停止")
	}
}

// watch 监控配置文件变化
func (cw *ConfigWatcher) watch() {
	for {
		select {
		case <-cw.ticker.C:
			cw.checkConfigChange()
		case <-cw.quit:
			return
		}
	}
}

// checkConfigChange 检查配置文件是否发生变化
func (cw *ConfigWatcher) checkConfigChange() {
	info, err := os.Stat("cron.json")
	if err != nil {
		logPrintf("检查配置文件状态失败: %v", err)
		return
	}

	if info.ModTime().After(cw.lastModTime) {
		logPrintf("检测到配置文件发生变化，正在重新加载...")
		cw.lastModTime = info.ModTime()
		reloadConfig()
	}
}

// reloadConfig 重新加载配置文件
func reloadConfig() {
	// 停止当前所有定时任务
	cronMgr.Stop()

	// 重新初始化定时任务管理器
	cronMgr = cron.New(cron.WithSeconds())

	// 重新加载配置文件
	if err := loadConfig(); err != nil {
		logPrintf("重新加载配置文件失败: %v", err)
		return
	}

	// 重新注册所有定时任务
	if err := registerCronJobs(); err != nil {
		logPrintf("重新注册定时任务失败: %v", err)
		return
	}

	// 启动定时任务管理器
	cronMgr.Start()
	logPrintf("配置文件重新加载完成，共加载 %d 个任务", len(cronJobs))
}

// executeJob 执行单个任务
func executeJob(job CronJob) {
	startTime := time.Now()
	logPrintf("开始执行任务: %s", job.Mark)

	// 创建命令
	cmd := exec.Command("cmd", "/C", job.Cmd)

	// 执行命令并获取输出
	output, err := cmd.CombinedOutput()

	endTime := time.Now()
	duration := endTime.Sub(startTime)

	if err != nil {
		logPrintf("任务执行失败: %s, 错误: %v, 耗时: %v", job.Mark, err, duration)
	} else {
		logPrintf("任务执行成功: %s, 耗时: %v", job.Mark, duration)
	}

	// 记录命令输出（如果有的话）
	if len(output) > 0 {
		logPrintf("任务 【%s】 输出: \n%s", job.Mark, string(output))
	}
}
