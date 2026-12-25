"""DeleteRiskBehaviorHandler – 清理已完成工单的风控行为数据

数据范围:
    tb_riskorderbehavior（主）+ tb_riskorderbehavior_detail（明细）
    仅当关联工单已完成/关闭（WorkStatus in (9,10)），且该风控单下
    没有任何仍处于执行中（ExecuteStatus=0）的明细时才删除。

背景（后端 serviceplatform-api-service 调研结论）:
    两表唯一的读取入口是 MQ 回调 OutInterfaceService.RunBackRisk，
    它按主键精确查询（Id / RiskBehaviorId + Deleted=0），并在
    WorkStatus==10 时直接短路返回；代码库中没有「按工单列表读取」的场景。
    但明细的 ExecuteStatus=0 表示风控仍在运行，此时回调仍可能回来取数，
    因此必须保留（实测线上约 229 万行「工单已完成但明细未执行完」，
    且集中在最近半年，导致 retain_days 调小并不会提高可删量）。

说明:
    用主表 Id 做水位线（m.Id > last_id），配合 STRAIGHT_JOIN 走主键范围扫描，
    不依赖额外索引；若改成先 JOIN 工单表会让优化器选择工单表全表扫描。
"""
from __future__ import annotations

import datetime
import time

from base_handler import BaseHandler
from dbutil import connect, ph, write_job_log

SQL_SELECT_RISK = """
    /* STRAIGHT_JOIN 必须保留：强制按主表 Id 有序扫描，
       否则优化器会改用工单表全表扫描 + filesort（实测 cost 600 万） */
    SELECT STRAIGHT_JOIN m.Id AS RiskId, m.WorkOrderId
    FROM tb_riskorderbehavior m
    JOIN tb_workorderinfo w ON w.Id = m.WorkOrderId
    WHERE m.Deleted = 0
      AND w.Deleted = 0
      AND w.WorkStatus IN (9, 10)
      AND m.CreatedAt < DATE_ADD(CURDATE(), INTERVAL -%s DAY)
      AND m.Id > %s
      AND NOT EXISTS (
          SELECT 1 FROM tb_riskorderbehavior_detail d
          WHERE d.RiskBehaviorId = m.Id AND d.Deleted = 0 AND d.ExecuteStatus = 0
      )
    ORDER BY m.Id
    LIMIT %s
"""

SQL_DELETE_DETAIL = "DELETE FROM tb_riskorderbehavior_detail WHERE RiskBehaviorId IN ({}) AND Deleted = 0"
SQL_DELETE_RISK = "DELETE FROM tb_riskorderbehavior WHERE Id IN ({})"


class DeleteRiskBehaviorHandler(BaseHandler):
    def __init__(
        self,
        connection_kwargs: dict,
        config: dict,
        cut_off_time: datetime.time | None = None,
        db_resolver=None,
        log_label: str | None = None,
    ) -> None:
        if cut_off_time is None:
            cut_off_time = datetime.time(hour=23, minute=0, second=0)
        super().__init__(cut_off_time, log_label=log_label)

        config = config or {}
        self.conn_kwargs = connection_kwargs
        self.db_tag = config.get('_db_tag')
        self.batch_size = config.get('batch_size', 1000)
        self.pause_seconds = config.get('pause_seconds', 1)
        self.retain_days = config.get('retain_days', 180)
        # Id 水位线：每批处理后被删除的最大 Id，保证下一批继续往后推进
        self.last_id = ""

    # --------------------------------------------------------
    # Implementation
    # --------------------------------------------------------
    def _process_once(self) -> bool:
        try:
            return self._process_batch()
        except Exception as e:
            self.log.error(f"处理过程中发生错误: {e}")
            return True

    def _process_batch(self) -> bool:
        with connect(self.conn_kwargs) as conn:
            try:
                with conn.cursor() as cur:
                    cur.execute(SQL_SELECT_RISK, (self.retain_days, self.last_id, self.batch_size))
                    rows = cur.fetchall()

                if not rows:
                    self.log.info("没有更多已完成工单的风控数据需要删除")
                    return True

                risk_ids = [r["RiskId"] for r in rows]
                workorder_ids = [r["WorkOrderId"] for r in rows]
                self.last_id = risk_ids[-1]
                self.log.info(f"本批删除 {len(risk_ids)} 个风控单，关联工单: {sorted(set(workorder_ids))[:10]}...")

                # 日志表检查要在写入之前做（其内部会 commit，不能放在删除事务中间）
                job_log_ok = self._ensure_job_log(conn)
                with conn.cursor() as cur:
                    deleted_detail = cur.execute(SQL_DELETE_DETAIL.format(ph(risk_ids)), risk_ids)
                    deleted_risk = cur.execute(SQL_DELETE_RISK.format(ph(risk_ids)), risk_ids)
                    if job_log_ok:
                        write_job_log(conn, self.__class__.__name__, "delete", self.db_tag,
                                      list(zip(workorder_ids, risk_ids)))
                conn.commit()
                self.log.info(f"已删除风控明细 {deleted_detail} 行、风控主单 {deleted_risk} 行")

                if self.pause_seconds:
                    time.sleep(self.pause_seconds)
                return False
            except Exception as e:
                conn.rollback()
                self.log.error(f"删除风控数据时发生错误，已回滚本批: {e}")
                raise
