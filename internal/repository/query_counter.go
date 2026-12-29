package repository

import "gorm.io/gorm"

// DBForTest 暴露底层 *gorm.DB，仅供测试注入 callback 做查询计数与诊断；业务代码请继续使用 Repository 方法。
func (r *Repository) DBForTest() *gorm.DB { return r.db }
