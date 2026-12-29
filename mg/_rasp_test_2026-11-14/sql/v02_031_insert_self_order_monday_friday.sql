-- v02_031_insert_self_order_monday_friday.sql
-- {{ params.db1 }}: "db1": DB1
-- {{ params.db2 }}: "db2": DB2
-- {{ params.db3 }}: "db3": DB3
WITH 
cte_dt AS 
(
	SELECT 
	 	batch_id_dttm			AS batch_id_dttm	
		,batch_id_str			AS batch_id_str
		,toDate(datetime_id)	AS date_id
	--FROM rasp1_v02.packet_load_batch
	FROM {{ params.db1 }}.packet_load_batch
	--WHERE toDate(datetime_id) = toDate('2026-09-28')
	WHERE batch_id_dttm = '{{ ti.xcom_pull(task_ids="tg_check_data_id.check_001_wait_for_batch_id", key="batch_id_dttm") }}'
	ORDER BY batch_id_dttm DESC
	LIMIT 1
)
,
cte_prnt AS
(
	SELECT DISTINCT
		order_id								AS order_id
		,order_doc_date							AS order_doc_date
		,order_doc_num							AS order_doc_num
		,order_guid_uid							AS order_guid_uid
		,parent_order_id						AS parent_order_id
		,parent_order_doc_date					AS parent_order_doc_date
		,parent_order_doc_num					AS parent_order_doc_num
		,parent_order_guid_uid					AS parent_order_guid_uid
	FROM
		rasp2.open_orders_goods_history_rn
	WHERE
		date_id = (SELECT date_id FROM cte_dt LIMIT 1)
)
,
ard AS
(
	SELECT 
		rs.batch_id_dttm																	AS batch_id_dttm							
		,rs.batch_id_str																	AS batch_id_str	
		,rs.date_id																			AS date_id
		,rs.order_id																		AS order_id
		,rs.order_roznica_guid_uid															AS order_roznica_guid_uid
		,rs.total_sum																		AS total_sum
		,(rs.mipik_status_id = 1) 															AS is_11_not_oplachen_mip		-- Не оплчачен МИПиК
		,(rs.mipik_status_id = 2) 															AS is_21_design_mip				-- МИПиК у дизайнеров
		-- rs.doc_order_opn_guid_1C_uid = toUUID('00000000-0000-0000-0000-000000000000') и rs.kolichestvo_dolg_total = 0 - равносильны
		--,(rs.doc_order_opn_guid_1C_uid = toUUID('00000000-0000-0000-0000-000000000000') )	AS is_70_dostavka				-- Доставка в Рознице
		,(rs.kolichestvo_dolg_total = 0)													AS is_70_dostavka				-- Доставка в Рознице (mg-05.08.2026)
		,(rs.is_oplachen_roznica = 0)														AS is_12_not_oplachen_not_mip	-- Не оплчачен НЕ МИПиК
		,(
				rs.kolichestvo_dolg_total > 0				-- В 1С ОПН долг по заказу есть
				AND rs.row_number_parametry_zakaza = 0	 	-- ... но в распределение заказ не попал
			)																				AS is_31_not_in_raspredelenie	-- Не в распредедении (mg-05.08.2026)
		,(
				rs.is_po_prosbe_clienta_roznica = 1
				-- 27.05.2026 - вернул условие на ДатуДостаки (два вариант - ДатаДоставки позже ДатыДоговора и раньше): 
				AND rs.data_dostavki_roznica > rs.data_dostavki_dogovor_roznica
				-- Из ДатыДоставки вычитаем кол-во дней на доставку из Воронежа до клиента (параметры из словаря from_mssql.dict_city_delivery_days)
				AND (
						rs.data_dostavki_roznica 
						- INTERVAL dictGetOrDefault('from_mssql.dict_city_delivery_days', 'total_count_days', toString(rs.city_guid_uid), 7) DAY
					) >= (SELECT date_id FROM cte_dt LIMIT 1)			-- toDate('2026-04-17') 
			)																				AS is_41_perenes_po_zayavleniyu	-- Перенос доставки по заявлению
		,(
				rs.is_po_prosbe_clienta_roznica = 1
				-- 27.05.2026 - вернул условие на ДатуДостаки (два вариант - ДатаДоставки позже ДатыДоговора и раньше): 
				AND rs.data_dostavki_roznica <= rs.data_dostavki_dogovor_roznica
				-- Из ДатыДоставки вычитаем кол-во дней на доставку из Воронежа до клиента (параметры из словаря from_mssql.dict_city_delivery_days)
				AND (
						rs.data_dostavki_roznica 
						- INTERVAL dictGetOrDefault('from_mssql.dict_city_delivery_days', 'total_count_days', toString(rs.city_guid_uid), 7) DAY
					) >= (SELECT date_id FROM cte_dt LIMIT 1)			-- toDate('2026-04-17') 
			)																				AS is_42_perenes_po_prosbe_clienta	-- Перенос доставки по просьбе клиента
		,(rs.max_data_perenosa >= (SELECT date_id FROM cte_dt LIMIT 1) ) 	-- toDate('2026-04-17') ) 									
																							AS is_43_otkaz_ot_dostavki		-- Отказ клиента от доставки
		,(
				rs.count_deficit > 0
				AND rs.count_not_ispolzuemaya_create_date_modul_without_vypusk > 0
			)																				AS is_51_net_snyatogo_tovara	-- Нет снятого товара
		,(
				rs.count_deficit > 0
				AND rs.count_not_ispolzuemaya_create_date_modul_without_vypusk = 0
			)																				AS is_52_net_ne_snyatogo_tovara -- Нет НЕ снятого товара
		,rs.order_roznica_doc_num															AS order_roznica_doc_num
		,rs.order_roznica_doc_datetime														AS order_roznica_doc_datetime
		-- mg-28.09.2026 - Новое поле -----------------------------------------------------------------------------------------------------------
		,rs.unit_id																			AS unit_id
		,rs.unit_guid_uid																	AS unit_guid_uid
		,rs.unit_name																		AS unit_name
		-- mg-28.09.2026 - Новое поле -----------------------------------------------------------------------------------------------------------
		,rs.city_id																			AS city_id
		,rs.city_guid_uid																	AS city_guid_uid
		,rs.city_name																		AS city_name
		,rs.client_id																		AS client_id							-- V
		,rs.client_name																		AS client_name							-- V
		,rs.client_guid_uid																	AS client_guid_uid						-- V
		,rs.order_phone																		AS order_phone							-- V
		,rs.employee_id																		AS employee_id							-- V
		,rs.employee_name																	AS employee_name						-- V
		,rs.employee_guid_uid																AS employee_guid_uid					-- V
		,rs.is_mip																			AS is_mip								-- V
		,rs.is_kitchen																		AS is_kitchen							-- V
		,rs.mipik_status_id																	AS mipik_status_id -- 1 - Оплата, 2 - Дизайнер, 3 - Конструктор, 4 - Материалы, 5 - Производство, 6 - Логистика, 7 - Сервис
		,rs.mipik_status_name																AS mipik_status_name 					-- V
		,rs.mipik_status_order																AS mipik_status_order 					-- V
		,rs.mipik_collection_id																AS mipik_collection_id 					-- V
		,rs.mipik_collection_name															AS mipik_collection_name 				-- V
		,rs.mipik_collection_guid_uid														AS mipik_collection_guid_uid 			-- V
		,rs.mipik_assortiment_group_id														AS mipik_assortiment_group_id 			-- V
		,rs.mipik_assortiment_group_name													AS mipik_assortiment_group_name 		-- V
		,rs.mipik_assortiment_group_guid_uid												AS mipik_assortiment_group_guid_uid 	-- V
		,rs.mipik_customization_type_id														AS mipik_customization_type_id 			-- V
		,rs.mipik_customization_type_name													AS mipik_customization_type_name 		-- V
		,rs.mipik_customization_type_guid_uid												AS mipik_customization_type_guid_uid 	-- V
		,rs.mipik_trek_mik_name																AS mipik_trek_mik_name					-- V
		,rs.mipik_trek_mik_guid_uid															AS mipik_trek_mik_guid_uid				-- V
		,rs.max_data_perenosa																AS max_data_perenosa 					-- V
		,rs.count_perenosov																	AS count_perenosov 				-- !!!!!!!!!!!!!! Добавить
		,rs.row_number_parametry_zakaza														AS row_number_parametry_zakaza	-- !!!!!!!!!!!!!! Добавить
		,rs.is_oplachen_roznica																AS is_oplachen_roznica 					-- V
		,rs.is_po_prosbe_clienta_roznica													AS is_po_prosbe_clienta_roznica 		-- V 
		,rs.data_dostavki_dogovor_roznica													AS data_dostavki_dogovor_roznica 		-- V
		,rs.data_dostavki_roznica															AS data_dostavki_roznica 				-- V
		,rs.data_otsechki  																	AS data_otsechki 						-- V
		,rs.data_komplekta																	AS data_komplekta 						-- V
		,rs.data_celevaya																	AS data_celevaya 						-- V
		-- mg-28.09.2026 - Новые поля -----------------------------------------------------------------------------------------------------------
		,rs.data_vyhoda_iz_proizvodstva														AS data_vyhoda_iz_proizvodstva
		,rs.data_sborki_rasp																AS data_sborki_rasp
		,rs.data_otgruzki_iz_Voronezh_rasp													AS data_otgruzki_iz_Voronezh_rasp
		,rs.data_reserva_rasp																AS data_reserva_rasp
		-- mg-28.09.2026 - Новые поля -----------------------------------------------------------------------------------------------------------
		,rs.kommentarii_roznica																AS kommentarii_roznica 					-- V
		,rs.kolichestvo_dolg_total															AS kolichestvo_dolg_total 		-- !!!!!!!!!!!!!! Добавить
		,dictGetOrDefault('from_mssql.dict_city_delivery_days', 'total_count_days', toString(rs.city_guid_uid), 7) AS norma_days_dostavki_iz_voronezha
		-- mg-28.09.2026 - Новое поле -----------------------------------------------------------------------------------------------------------
		,rs.order_deficit_info																AS order_deficit_info
	FROM 
		--rasp2_v02.all_orders	AS rs
		{{ params.db2 }}.all_orders	AS rs
	WHERE 
		rs.batch_id_dttm = (SELECT batch_id_dttm FROM cte_dt LIMIT 1)
)  																
,
tp AS
(
	SELECT
		agg.order_guid_uid											AS order_guid_uid				
		,if(agg.has_std1_sum > 0, 1, 0) 							AS has_std1
		,if(agg.is_deficit_std1_sum > 0, 1, 0) 						AS is_deficit_std1
		,agg.total_sum_std1_sum										AS total_sum_std1				
		,if(agg.has_std2_sum > 0, 1, 0) 							AS has_std2
		,if(agg.is_deficit_std2_sum > 0, 1, 0) 						AS is_deficit_std2
		,agg.total_sum_std2_sum										AS total_sum_std2				
		,if(agg.has_mip_sum > 0, 1, 0) 								AS has_mip
		,if(agg.is_deficit_mip_sum > 0, 1, 0) 						AS is_deficit_mip
		,agg.total_sum_mip_sum										AS total_sum_mip				
		,if(agg.has_kich_sum > 0, 1, 0) 							AS has_kich
		,if(agg.is_deficit_kich_sum > 0, 1, 0) 						AS is_deficit_kich
		,agg.total_sum_kich_sum										AS total_sum_kich				
		,if(agg.has_stor_sum > 0, 1, 0) 							AS has_stor
		,if(agg.is_deficit_stor_sum > 0, 1, 0) 						AS is_deficit_stor
		,agg.total_sum_stor_sum										AS total_sum_stor				
		,if(agg.has_matr_sum > 0, 1, 0) 							AS has_matr
		,if(agg.is_deficit_matr_sum > 0, 1, 0) 						AS is_deficit_matr
		,agg.total_sum_matr_sum										AS total_sum_matr				
		,if(agg.has_tech_sum > 0, 1, 0) 							AS has_tech
		,if(agg.is_deficit_tech_sum > 0, 1, 0) 						AS is_deficit_tech
		,agg.total_sum_tech_sum										AS total_sum_tech				
		,if(agg.has_other_sum > 0, 1, 0) 							AS has_other
		,if(agg.is_deficit_other_sum > 0, 1, 0)		 				AS is_deficit_other
		,agg.total_sum_other_sum									AS total_sum_other				
		,if(agg.has_serv_sum > 0, 1, 0) 							AS has_serv
		,agg.total_sum_serv_sum										AS total_sum_serv				
	FROM
	(
		SELECT
			order_guid_uid										AS order_guid_uid			
			,sum(has_std1) 				 						AS has_std1_sum
			,sum(is_deficit_std1) 				 				AS is_deficit_std1_sum
			--,sum(has_std1 * kolichestvo_total * avg_price)		AS total_sum_std1_sum	
			,sum(has_std1 * open_order_total_sum)				AS total_sum_std1_sum		
			,sum(has_std2) 				 						AS has_std2_sum
			,sum(is_deficit_std2) 				 				AS is_deficit_std2_sum
			--,sum(has_std2 * kolichestvo_total * avg_price)		AS total_sum_std2_sum	
			,sum(has_std2 * open_order_total_sum)				AS total_sum_std2_sum		
			,sum(has_mip)				 						AS has_mip_sum
			,sum(is_deficit_mip)			 					AS is_deficit_mip_sum
			--,sum(has_mip * kolichestvo_total * avg_price)		AS total_sum_mip_sum	
			,sum(has_mip * open_order_total_sum)				AS total_sum_mip_sum			
			,sum(has_kich) 										AS has_kich_sum
			,sum(is_deficit_kich) 				 				AS is_deficit_kich_sum
			--,sum(has_kich * kolichestvo_total * avg_price)		AS total_sum_kich_sum	
			,sum(has_kich * open_order_total_sum)				AS total_sum_kich_sum			
			,sum(has_stor) 				 						AS has_stor_sum
			,sum(is_deficit_stor) 								AS is_deficit_stor_sum
			--,sum(has_stor * kolichestvo_total * avg_price)		AS total_sum_stor_sum	
			,sum(has_stor * open_order_total_sum)				AS total_sum_stor_sum				
			,sum(has_matr) 										AS has_matr_sum
			,sum(is_deficit_matr)				 				AS is_deficit_matr_sum
			--,sum(has_matr * kolichestvo_total * avg_price)		AS total_sum_matr_sum	
			,sum(has_matr * open_order_total_sum)				AS total_sum_matr_sum			
			,sum(has_tech) 				 						AS has_tech_sum
			,sum(is_deficit_tech) 				 				AS is_deficit_tech_sum
			--,sum(has_tech * kolichestvo_total * avg_price)		AS total_sum_tech_sum	
			,sum(has_tech * open_order_total_sum)				AS total_sum_tech_sum		
			,sum(has_other)  									AS has_other_sum
			,sum(is_deficit_other) 				 				AS is_deficit_other_sum
			--,sum(has_other * kolichestvo_total * avg_price)		AS total_sum_other_sum	
			,sum(has_other * open_order_total_sum)				AS total_sum_other_sum	
			,sum(has_serv) 				 						AS has_serv_sum
			--,sum(has_serv * kolichestvo_total * avg_price)		AS total_sum_serv_sum	
			,sum(has_serv * open_order_total_sum)				AS total_sum_serv_sum			
		FROM 
			--rasp2_v02.all_goods
			{{ params.db2 }}.all_goods
		WHERE
			batch_id_dttm = (SELECT batch_id_dttm FROM cte_dt LIMIT 1)
		GROUP BY 
			order_guid_uid
	) AS agg
) 															
,
sn AS
(
	SELECT DISTINCT
		pnt.order_guid_uid							AS order_guid_uid					-- GUID Заказ покупателя в 1С УТ
		,pnt.parent_order_guid_uid					AS parent_order_guid_uid			-- GUID Основной Заказ покуп. розница в 1С ОПН
		,if(
			pnt.parent_order_guid_uid = toUUID('00000000-0000-0000-0000-000000000000')
			,pnt.order_id	
			,pnt.parent_order_id
		)											AS full_order_id
		,if(
			pnt.parent_order_guid_uid = toUUID('00000000-0000-0000-0000-000000000000')
			,pnt.order_guid_uid		
			,pnt.parent_order_guid_uid
		)											AS full_order_roznica_guid_uid			-- GUID Заказ покупателя в 1С УТ
		,if(
			pnt.parent_order_guid_uid = toUUID('00000000-0000-0000-0000-000000000000')
			,pnt.order_doc_num		
			,pnt.parent_order_doc_num
		)											AS full_order_roznica_number
		,if(
			pnt.parent_order_guid_uid = toUUID('00000000-0000-0000-0000-000000000000')
			,pnt.order_doc_date	
			,pnt.parent_order_doc_date
		)											AS full_order_roznica_date
		,if(
			pnt.parent_order_guid_uid = toUUID('00000000-0000-0000-0000-000000000000')
				and slv.parent_order_guid_uid = toUUID('00000000-0000-0000-0000-000000000000')
			,0
			,1
		)											AS is_link_order
	FROM 
		cte_prnt 								AS pnt	
		ANY LEFT JOIN 	-- Может быть несколько подчиненных заказов. Нужен только один факт подчиненного заказа -> ANY JOIN
			(
				SELECT DISTINCT 
					parent_order_guid_uid		-- GUID Заказ покупателя розница в 1С ОПН
	 		 	FROM 
	 		 		cte_prnt
		 	 ) 									AS slv
		 	ON pnt.order_guid_uid = slv.parent_order_guid_uid
) 																
,
cte AS 
(
	SELECT
		ard.batch_id_dttm												AS batch_id_dttm							
		,ard.batch_id_str												AS batch_id_str							
		,now('Europe/Moscow')											AS create_dttm
		,ard.date_id													AS date_id
		,ard.order_id													AS order_id
		,ard.order_roznica_guid_uid										AS order_roznica_guid_uid
		,ard.order_roznica_doc_num										AS order_roznica_doc_num
		,ard.order_roznica_doc_datetime									AS order_roznica_doc_datetime
		-- mg-28.09.2026 - Новое поле -----------------------------------------------------------------------------------------------------------
		,ard.unit_id													AS unit_id
		,ard.unit_guid_uid												AS unit_guid_uid
		,ard.unit_name													AS unit_name
		-- mg-28.09.2026 - Новое поле -----------------------------------------------------------------------------------------------------------
		,ard.city_id													AS city_id
		,ard.city_guid_uid												AS city_guid_uid
		,ard.city_name													AS city_name
		,if(
			sn.full_order_roznica_guid_uid = toUUID('00000000-0000-0000-0000-000000000000')
			,ard.order_id	
			,sn.full_order_id
		)																AS full_order_id
		,if(
			sn.full_order_roznica_guid_uid = toUUID('00000000-0000-0000-0000-000000000000')
			,ard.order_roznica_guid_uid	
			,sn.full_order_roznica_guid_uid
		)																AS full_order_roznica_guid_uid
		,if(
			sn.full_order_roznica_guid_uid = toUUID('00000000-0000-0000-0000-000000000000')
			,ard.order_roznica_doc_num	
			,sn.full_order_roznica_number
		)																AS full_order_roznica_number
		,if(
			sn.full_order_roznica_guid_uid = toUUID('00000000-0000-0000-0000-000000000000')
			,ard.order_roznica_doc_datetime	
			,sn.full_order_roznica_date
		)																AS full_order_roznica_datetime		
		,sn.is_link_order												AS is_link_order
		,ard.total_sum													AS total_sum_total
		,multiIf( 
			ard.is_11_not_oplachen_mip,				1	
			,ard.is_21_design_mip,					1
			,ard.is_70_dostavka,					3	
			,ard.is_12_not_oplachen_not_mip,		2
			,ard.is_41_perenes_po_zayavleniyu,		2
			,ard.is_42_perenes_po_prosbe_clienta,	2
			,ard.is_43_otkaz_ot_dostavki,			2
			,ard.is_31_not_in_raspredelenie,		2	
			,ard.is_51_net_snyatogo_tovara,			2
			,ard.is_52_net_ne_snyatogo_tovara,		2
			,2
		)																AS source_stage_id
		,multiIf( 
			ard.is_11_not_oplachen_mip,				10	
			,ard.is_21_design_mip,					20
			,ard.is_70_dostavka,					70	
			,ard.is_12_not_oplachen_not_mip,		10
			,ard.is_41_perenes_po_zayavleniyu,		40
			,ard.is_42_perenes_po_prosbe_clienta,	40
			,ard.is_43_otkaz_ot_dostavki,			40
			,ard.is_31_not_in_raspredelenie,		30	
			,ard.is_51_net_snyatogo_tovara,			50
			,ard.is_52_net_ne_snyatogo_tovara,		50
			,60
		)																AS order_stage_id
		,multiIf( 
			ard.is_11_not_oplachen_mip,				110	
			,ard.is_21_design_mip,					210
			,ard.is_70_dostavka,					710	
			,ard.is_12_not_oplachen_not_mip,		120
			,ard.is_41_perenes_po_zayavleniyu,		410
			,ard.is_42_perenes_po_prosbe_clienta,	420
			,ard.is_43_otkaz_ot_dostavki,			430
			,ard.is_31_not_in_raspredelenie,		310		
			,ard.is_51_net_snyatogo_tovara,			510
			,ard.is_52_net_ne_snyatogo_tovara,		520
			,610
		)																AS order_sub_stage_id
		,tp.has_std1													AS has_std1
		,tp.is_deficit_std1												AS is_deficit_std1	
		,tp.total_sum_std1												AS total_sum_std1
		,tp.has_std2													AS has_std2
		,tp.is_deficit_std2												AS is_deficit_std2
		,tp.total_sum_std2												AS total_sum_std2
		,tp.has_mip														AS has_mip
		,tp.is_deficit_mip												AS is_deficit_mip	
		,tp.total_sum_mip												AS total_sum_mip
		,tp.has_kich													AS has_kich
		,tp.is_deficit_kich												AS is_deficit_kich
		,tp.total_sum_kich												AS total_sum_kich
		,tp.has_stor													AS has_stor
		,tp.is_deficit_stor												AS is_deficit_stor
		,tp.total_sum_stor												AS total_sum_stor
		,tp.has_matr													AS has_matr
		,tp.is_deficit_matr												AS is_deficit_matr
		,tp.total_sum_matr												AS total_sum_matr
		,tp.has_tech													AS has_tech
		,tp.is_deficit_tech												AS is_deficit_tech
		,tp.total_sum_tech												AS total_sum_tech
		,tp.has_other													AS has_other
		,tp.is_deficit_other											AS is_deficit_other
		,tp.total_sum_other												AS total_sum_other
		,tp.has_serv													AS has_serv
		,tp.total_sum_serv												AS total_sum_serv
		,if(
				(
					tp.has_std1 
					+ tp.has_std2 
					+ tp.has_mip 
					+ tp.has_kich 
					+ tp.has_stor 
					+ tp.has_matr 
					+ tp.has_tech 
					+ tp.has_other
				) > 0
			,1
			,0
		)																AS has_total_products
		,if(
				(
					tp.is_deficit_std1 
					+ tp.is_deficit_std2 
					+ tp.is_deficit_mip 
					+ tp.is_deficit_kich 
					+ tp.is_deficit_stor 
					+ tp.is_deficit_matr 
					+ tp.is_deficit_tech 
					+ tp.is_deficit_other
				) > 0
			,1
			,0
		)																AS has_total_deficit
		,0																AS is_partial_full_order_exit
		,ard.client_id													AS client_id							-- V
		,ard.client_name												AS client_name							-- V
		,ard.client_guid_uid											AS client_guid_uid						-- V
		,ard.order_phone												AS order_phone							-- V
		,ard.employee_id												AS employee_id							-- V
		,ard.employee_name												AS employee_name						-- V
		,ard.employee_guid_uid											AS employee_guid_uid					-- V
		,ard.is_mip														AS is_mip								-- V
		,ard.is_kitchen													AS is_kitchen							-- V
		,ard.mipik_status_id											AS mipik_status_id						-- V 1 - Оплата, 2 - Дизайнер, 3 - Конструктор, 4 - Материалы, 5 - Производство, 6 - Логистика, 7 - Сервис
		,ard.mipik_status_name											AS mipik_status_name					-- V
		,ard.mipik_status_order											AS mipik_status_order					-- V
		,ard.mipik_collection_id										AS mipik_collection_id					-- V
		,ard.mipik_collection_name										AS mipik_collection_name 				-- V
		,ard.mipik_collection_guid_uid									AS mipik_collection_guid_uid 			-- V
		,ard.mipik_assortiment_group_id									AS mipik_assortiment_group_id 			-- V
		,ard.mipik_assortiment_group_name								AS mipik_assortiment_group_name 		-- V
		,ard.mipik_assortiment_group_guid_uid							AS mipik_assortiment_group_guid_uid 	-- V
		,ard.mipik_customization_type_id								AS mipik_customization_type_id 			-- V
		,ard.mipik_customization_type_name								AS mipik_customization_type_name 		-- V
		,ard.mipik_customization_type_guid_uid							AS mipik_customization_type_guid_uid 	-- V
		,ard.mipik_trek_mik_name										AS mipik_trek_mik_name					-- V
		,ard.mipik_trek_mik_guid_uid									AS mipik_trek_mik_guid_uid				-- V
		,ard.max_data_perenosa											AS max_data_perenosa 					-- V
		,ard.count_perenosov 											AS count_perenosov 				-- !!!!!!!!!!!!!!!!!!!!!!!!!!!! Добавить
		,ard.row_number_parametry_zakaza								AS row_number_parametry_zakaza	-- !!!!!!!!!!!!!!!!!!!!!!!!!!!! Добавить
		,ard.is_oplachen_roznica										AS is_oplachen_roznica 					-- V
		,ard.is_po_prosbe_clienta_roznica								AS is_po_prosbe_clienta_roznica 		-- V 
		,ard.data_dostavki_dogovor_roznica								AS data_dostavki_dogovor_roznica 		-- V
		,ard.data_dostavki_roznica										AS data_dostavki_roznica 				-- V
		,ard.data_otsechki  											AS data_otsechki 						-- V
		,ard.data_komplekta												AS data_komplekta 						-- V
		,ard.data_celevaya												AS data_celevaya 						-- V
		-- mg-28.09.2026 - Новые поля -----------------------------------------------------------------------------------------------------------
		,ard.data_vyhoda_iz_proizvodstva								AS data_vyhoda_iz_proizvodstva
		,ard.data_sborki_rasp											AS data_sborki_rasp
		,ard.data_otgruzki_iz_Voronezh_rasp								AS data_otgruzki_iz_Voronezh_rasp
		,ard.data_reserva_rasp											AS data_reserva_rasp
		-- mg-28.09.2026 - Новые поля -----------------------------------------------------------------------------------------------------------	
		,ard.kommentarii_roznica										AS kommentarii_roznica					-- V
		,ard.kolichestvo_dolg_total										AS kolichestvo_dolg_total		-- !!!!!!!!!!!!!!!!!!!!!!!!!!!! Добавить
		,ard.norma_days_dostavki_iz_voronezha							AS norma_days_dostavki_iz_voronezha		-- V
		-- mg-28.09.2026 - Новое поле -----------------------------------------------------------------------------------------------------------
		,ard.order_deficit_info											AS order_deficit_info
	FROM
		ard
		-- has и is_deficit всех типов
		INNER JOIN tp
			ON ard.order_roznica_guid_uid = tp.order_guid_uid
		-- Обогащение
		LEFT JOIN sn
			ON ard.order_roznica_guid_uid = sn.order_guid_uid	
	WHERE
		-- 2026-07-22 - Только заказы, которые содержат продукцию (а не только услуги)
		(
			tp.has_std1 
			+ tp.has_std2 
			+ tp.has_mip 
			+ tp.has_kich 
			+ tp.has_stor 
			+ tp.has_matr 
			+ tp.has_tech 
			+ tp.has_other
		) > 0		
)
INSERT INTO {{ params.db3 }}.self_order(
--INSERT INTO rasp3_v02.self_order(
	batch_id_dttm							
	,batch_id_str							
	,create_dttm
	-- mg-07.11.2026 - Новые поля -----------------------------------------------------------------------------------------------------------
	,key_pk_dec_date_id_self_order_id
	,key_fk_dec_date_id_full_order_id
	-- mg-07.11.2026 - Новые поля -----------------------------------------------------------------------------------------------------------
	,date_id 
	,order_id
	,order_roznica_guid_uid 
	,order_roznica_doc_num
	,order_roznica_doc_datetime
	-- mg-28.09.2026 - Новое поле -----------------------------------------------------------------------------------------------------------
	,unit_id
	,unit_guid_uid
	,unit_name
	-- mg-28.09.2026 - Новое поле -----------------------------------------------------------------------------------------------------------
	,city_id
	,city_guid_uid
	,city_name
	,full_order_id
	,full_order_roznica_guid_uid 
	,full_order_roznica_number
	,full_order_roznica_datetime
	,is_link_order 
	,total_sum_total 
	,source_stage_id 
	,source_stage_name 
	,order_stage_id 
	,order_stage_name 
	,order_sub_stage_id 
	,order_sub_stage_name 
	,has_std1 
	,is_deficit_std1 	
	,total_sum_std1 
	,has_std2 
	,is_deficit_std2 
	,total_sum_std2 
	,has_mip 
	,is_deficit_mip 
	,total_sum_mip 
	,has_kich 
	,is_deficit_kich 
	,total_sum_kich 
	,has_stor 
	,is_deficit_stor 
	,total_sum_stor 
	,has_matr 
	,is_deficit_matr 
	,total_sum_matr 
	,has_tech 
	,is_deficit_tech 
	,total_sum_tech 
	,has_other 
	,is_deficit_other 
	,total_sum_other 
	,has_serv 
	,total_sum_serv 
	,has_total_products					-- !!!!!!!!!!!!!!!!!!!!!!!!!!!! Добавить
	,has_total_deficit					-- !!!!!!!!!!!!!!!!!!!!!!!!!!!! Добавить
	,is_partial_full_order_exit			-- !!!!!!!!!!!!!!!!!!!!!!!!!!!! Добавить
	,client_id								-- V
	,client_name							-- V
	,client_guid_uid						-- V
	,order_phone							-- V
	,employee_id							-- V
	,employee_name							-- V
	,employee_guid_uid						-- V
	,is_mip									-- V
	,is_kitchen								-- V
	,mipik_status_id						-- V -- 1 - Оплата, 2 - Дизайнер, 3 - Конструктор, 4 - Материалы, 5 - Производство, 6 - Логистика, 7 - Сервис
	,mipik_status_name						-- V
	,mipik_status_order						-- V
	,mipik_collection_id					-- V
	,mipik_collection_name 					-- V
	,mipik_collection_guid_uid 				-- V
	,mipik_assortiment_group_id 			-- V
	,mipik_assortiment_group_name 			-- V
	,mipik_assortiment_group_guid_uid 		-- V
	,mipik_customization_type_id 			-- V
	,mipik_customization_type_name 			-- V
	,mipik_customization_type_guid_uid 		-- V
	,mipik_trek_mik_name					-- V
	,mipik_trek_mik_guid_uid				-- V
	,max_data_perenosa 						-- V
	,count_perenosov				-- !!!!!!!!!!!!!!!!!!!!!!!!!!!! Добавить
	,row_number_parametry_zakaza	-- !!!!!!!!!!!!!!!!!!!!!!!!!!!! Добавить
	,is_oplachen_roznica 					-- V
	,is_po_prosbe_clienta_roznica 			-- V 
	,data_dostavki_dogovor_roznica 			-- V
	,data_dostavki_roznica 					-- V
	,data_otsechki 							-- V
	,data_komplekta 						-- V
	,data_celevaya 							-- V
	-- mg-28.09.2026 - Новые поля -----------------------------------------------------------------------------------------------------------
	,data_vyhoda_iz_proizvodstva
	,data_sborki_rasp
	,data_otgruzki_iz_Voronezh_rasp
	,data_reserva_rasp
	-- mg-28.09.2026 - Новые поля -----------------------------------------------------------------------------------------------------------	
	,kommentarii_roznica					-- V
	,kolichestvo_dolg_total			-- !!!!!!!!!!!!!!!!!!!!!!!!!!!! Добавить	
	,norma_days_dostavki_iz_voronezha		-- V
	-- mg-28.09.2026 - Новое поле -----------------------------------------------------------------------------------------------------------
	,self_order_deficit_info
)
SELECT
	cte.batch_id_dttm																					AS batch_id_dttm							
	,cte.batch_id_str																					AS batch_id_str							
	,cte.create_dttm																					AS create_dttm
	-- mg-07.11.2026 - Новые поля -----------------------------------------------------------------------------------------------------------
	,toInt64(toYYYYMMDD(cte.date_id)) * 100_000_000_000 + toInt64(cte.order_id) 						AS key_pk_dec_date_id_self_order_id
	,toInt64(toYYYYMMDD(cte.date_id)) * 100_000_000_000 + toInt64(argMax(cte.full_order_id, tuple(cte.data_komplekta, cte.data_otsechki))) 	AS key_fk_dec_date_id_full_order_id
	-- mg-07.11.2026 - Новые поля -----------------------------------------------------------------------------------------------------------
	,cte.date_id																						AS date_id
	,cte.order_id																						AS order_id
	,argMax(cte.order_roznica_guid_uid, tuple(cte.data_komplekta, cte.data_otsechki))					AS order_roznica_guid_uid
	,argMax(cte.order_roznica_doc_num, tuple(cte.data_komplekta, cte.data_otsechki))					AS order_roznica_doc_num
	,argMax(cte.order_roznica_doc_datetime, tuple(cte.data_komplekta, cte.data_otsechki))				AS order_roznica_doc_datetime
	-- mg-28.09.2026 - Новое поле -----------------------------------------------------------------------------------------------------------
	,argMax(cte.unit_id, tuple(cte.data_komplekta, cte.data_otsechki))									AS unit_id
	,argMax(cte.unit_guid_uid, tuple(cte.data_komplekta, cte.data_otsechki))							AS unit_guid_uid
	,argMax(cte.unit_name, tuple(cte.data_komplekta, cte.data_otsechki))								AS unit_name
	-- mg-28.09.2026 - Новое поле -----------------------------------------------------------------------------------------------------------
	,argMax(cte.city_id, tuple(cte.data_komplekta, cte.data_otsechki))									AS city_id
	,argMax(cte.city_guid_uid, tuple(cte.data_komplekta, cte.data_otsechki))							AS city_guid_uid
	,argMax(cte.city_name, tuple(cte.data_komplekta, cte.data_otsechki))								AS city_name
	,argMax(cte.full_order_id, tuple(cte.data_komplekta, cte.data_otsechki))							AS full_order_id
	,argMax(cte.full_order_roznica_guid_uid, tuple(cte.data_komplekta, cte.data_otsechki))				AS full_order_roznica_guid_uid
	,argMax(cte.full_order_roznica_number, tuple(cte.data_komplekta, cte.data_otsechki))				AS full_order_roznica_number
	,argMax(cte.full_order_roznica_datetime, tuple(cte.data_komplekta, cte.data_otsechki))				AS full_order_roznica_datetime		
	,argMax(cte.is_link_order, tuple(cte.data_komplekta, cte.data_otsechki))							AS is_link_order
	,argMax(cte.total_sum_total, tuple(cte.data_komplekta, cte.data_otsechki))							AS total_sum_total
	,argMax(cte.source_stage_id, tuple(cte.data_komplekta, cte.data_otsechki))							AS source_stage_id
	,''																									AS source_stage_name
	,argMax(cte.order_stage_id, tuple(cte.data_komplekta, cte.data_otsechki))							AS order_stage_id
	,''																									AS order_stage_name
	,argMax(cte.order_sub_stage_id, tuple(cte.data_komplekta, cte.data_otsechki))						AS order_sub_stage_id
	,''																									AS order_sub_stage_name
	,argMax(cte.has_std1, tuple(cte.data_komplekta, cte.data_otsechki))									AS has_std1
	,argMax(cte.is_deficit_std1, tuple(cte.data_komplekta, cte.data_otsechki))							AS is_deficit_std1
	,argMax(cte.total_sum_std1, tuple(cte.data_komplekta, cte.data_otsechki))							AS total_sum_std1
	,argMax(cte.has_std2, tuple(cte.data_komplekta, cte.data_otsechki))									AS has_std2
	,argMax(cte.is_deficit_std2, tuple(cte.data_komplekta, cte.data_otsechki))							AS is_deficit_std2
	,argMax(cte.total_sum_std2, tuple(cte.data_komplekta, cte.data_otsechki))							AS total_sum_std2
	,argMax(cte.has_mip, tuple(cte.data_komplekta, cte.data_otsechki))									AS has_mip
	,argMax(cte.is_deficit_mip, tuple(cte.data_komplekta, cte.data_otsechki))							AS is_deficit_mip
	,argMax(cte.total_sum_mip, tuple(cte.data_komplekta, cte.data_otsechki))							AS total_sum_mip
	,argMax(cte.has_kich, tuple(cte.data_komplekta, cte.data_otsechki))									AS has_kich
	,argMax(cte.is_deficit_kich, tuple(cte.data_komplekta, cte.data_otsechki))							AS is_deficit_kich
	,argMax(cte.total_sum_kich, tuple(cte.data_komplekta, cte.data_otsechki))							AS total_sum_kich
	,argMax(cte.has_stor, tuple(cte.data_komplekta, cte.data_otsechki))									AS has_stor
	,argMax(cte.is_deficit_stor, tuple(cte.data_komplekta, cte.data_otsechki))							AS is_deficit_stor
	,argMax(cte.total_sum_stor, tuple(cte.data_komplekta, cte.data_otsechki))							AS total_sum_stor
	,argMax(cte.has_matr, tuple(cte.data_komplekta, cte.data_otsechki))									AS has_matr
	,argMax(cte.is_deficit_matr, tuple(cte.data_komplekta, cte.data_otsechki))							AS is_deficit_matr
	,argMax(cte.total_sum_matr, tuple(cte.data_komplekta, cte.data_otsechki))							AS total_sum_matr
	,argMax(cte.has_tech, tuple(cte.data_komplekta, cte.data_otsechki))									AS has_tech
	,argMax(cte.is_deficit_tech, tuple(cte.data_komplekta, cte.data_otsechki))							AS is_deficit_tech
	,argMax(cte.total_sum_tech, tuple(cte.data_komplekta, cte.data_otsechki))							AS total_sum_tech
	,argMax(cte.has_other, tuple(cte.data_komplekta, cte.data_otsechki))								AS has_other
	,argMax(cte.is_deficit_other, tuple(cte.data_komplekta, cte.data_otsechki))							AS is_deficit_other
	,argMax(cte.total_sum_other, tuple(cte.data_komplekta, cte.data_otsechki))							AS total_sum_other
	,argMax(cte.has_serv, tuple(cte.data_komplekta, cte.data_otsechki))									AS has_serv
	,argMax(cte.total_sum_serv, tuple(cte.data_komplekta, cte.data_otsechki))							AS total_sum_serv
	,argMax(cte.has_total_products, tuple(cte.data_komplekta, cte.data_otsechki))						AS has_total_products
	,argMax(cte.has_total_deficit, tuple(cte.data_komplekta, cte.data_otsechki))						AS has_total_deficit
	,argMax(cte.is_partial_full_order_exit, tuple(cte.data_komplekta, cte.data_otsechki))				AS is_partial_full_order_exit
	,argMax(cte.client_id, tuple(cte.data_komplekta, cte.data_otsechki))								AS client_id							-- V
	,argMax(cte.client_name, tuple(cte.data_komplekta, cte.data_otsechki))								AS client_name							-- V
	,argMax(cte.client_guid_uid, tuple(cte.data_komplekta, cte.data_otsechki))							AS client_guid_uid						-- V
	,argMax(cte.order_phone, tuple(cte.data_komplekta, cte.data_otsechki))								AS order_phone							-- V
	,argMax(cte.employee_id, tuple(cte.data_komplekta, cte.data_otsechki))								AS employee_id							-- V
	,argMax(cte.employee_name, tuple(cte.data_komplekta, cte.data_otsechki))							AS employee_name						-- V
	,argMax(cte.employee_guid_uid, tuple(cte.data_komplekta, cte.data_otsechki))						AS employee_guid_uid					-- V
	,argMax(cte.is_mip, tuple(cte.data_komplekta, cte.data_otsechki))									AS is_mip								-- V
	,argMax(cte.is_kitchen, tuple(cte.data_komplekta, cte.data_otsechki))								AS is_kitchen							-- V
	,argMax(cte.mipik_status_id, tuple(cte.data_komplekta, cte.data_otsechki))							AS mipik_status_id						-- V 1 - Оплата, 2 - Дизайнер, 3 - Конструктор, 4 - Материалы, 5 - Производство, 6 - Логистика, 7 - Сервис
	,argMax(cte.mipik_status_name, tuple(cte.data_komplekta, cte.data_otsechki))						AS mipik_status_name					-- V
	,argMax(cte.mipik_status_order, tuple(cte.data_komplekta, cte.data_otsechki))						AS mipik_status_order					-- V
	,argMax(cte.mipik_collection_id, tuple(cte.data_komplekta, cte.data_otsechki))						AS mipik_collection_id					-- V
	,argMax(cte.mipik_collection_name, tuple(cte.data_komplekta, cte.data_otsechki))					AS mipik_collection_name 				-- V
	,argMax(cte.mipik_collection_guid_uid, tuple(cte.data_komplekta, cte.data_otsechki))				AS mipik_collection_guid_uid 			-- V
	,argMax(cte.mipik_assortiment_group_id, tuple(cte.data_komplekta, cte.data_otsechki))				AS mipik_assortiment_group_id 			-- V
	,argMax(cte.mipik_assortiment_group_name, tuple(cte.data_komplekta, cte.data_otsechki))				AS mipik_assortiment_group_name 		-- V
	,argMax(cte.mipik_assortiment_group_guid_uid, tuple(cte.data_komplekta, cte.data_otsechki))			AS mipik_assortiment_group_guid_uid 	-- V
	,argMax(cte.mipik_customization_type_id, tuple(cte.data_komplekta, cte.data_otsechki))				AS mipik_customization_type_id 			-- V
	,argMax(cte.mipik_customization_type_name, tuple(cte.data_komplekta, cte.data_otsechki))			AS mipik_customization_type_name 		-- V
	,argMax(cte.mipik_customization_type_guid_uid, tuple(cte.data_komplekta, cte.data_otsechki))		AS mipik_customization_type_guid_uid 	-- V
	,argMax(cte.mipik_trek_mik_name, tuple(cte.data_komplekta, cte.data_otsechki))						AS mipik_trek_mik_name					-- V
	,argMax(cte.mipik_trek_mik_guid_uid, tuple(cte.data_komplekta, cte.data_otsechki))					AS mipik_trek_mik_guid_uid				-- V
	,argMax(cte.max_data_perenosa, tuple(cte.data_komplekta, cte.data_otsechki))						AS max_data_perenosa 					-- V
	,argMax(cte.count_perenosov, tuple(cte.data_komplekta, cte.data_otsechki))							AS count_perenosov 				-- !!!!!!!!!!!!!! Добавить
	,argMax(cte.row_number_parametry_zakaza, tuple(cte.data_komplekta, cte.data_otsechki))				AS row_number_parametry_zakaza	-- !!!!!!!!!!!!!! Добавить
	,argMax(cte.is_oplachen_roznica, tuple(cte.data_komplekta, cte.data_otsechki))						AS is_oplachen_roznica 					-- V
	,argMax(cte.is_po_prosbe_clienta_roznica, tuple(cte.data_komplekta, cte.data_otsechki))				AS is_po_prosbe_clienta_roznica 		-- V 
	,argMax(cte.data_dostavki_dogovor_roznica, tuple(cte.data_komplekta, cte.data_otsechki))			AS data_dostavki_dogovor_roznica 		-- V
	,argMax(cte.data_dostavki_roznica, tuple(cte.data_komplekta, cte.data_otsechki))					AS data_dostavki_roznica 				-- V
	,argMax(cte.data_otsechki, tuple(cte.data_komplekta, cte.data_otsechki))  							AS data_otsechki 						-- V
	,argMax(cte.data_komplekta, tuple(cte.data_komplekta, cte.data_otsechki))							AS data_komplekta 						-- V
	,argMax(cte.data_celevaya, tuple(cte.data_komplekta, cte.data_otsechki))							AS data_celevaya 						-- V
	-- mg-28.09.2026 - Новые поля -----------------------------------------------------------------------------------------------------------
	,argMax(cte.data_vyhoda_iz_proizvodstva, tuple(cte.data_komplekta, cte.data_otsechki))				AS data_vyhoda_iz_proizvodstva
	,argMax(cte.data_sborki_rasp, tuple(cte.data_komplekta, cte.data_otsechki))							AS data_sborki_rasp
	,argMax(cte.data_otgruzki_iz_Voronezh_rasp, tuple(cte.data_komplekta, cte.data_otsechki))			AS data_otgruzki_iz_Voronezh_rasp
	,argMax(cte.data_reserva_rasp, tuple(cte.data_komplekta, cte.data_otsechki))						AS data_reserva_rasp
	-- mg-28.09.2026 - Новые поля -----------------------------------------------------------------------------------------------------------
	,argMax(cte.kommentarii_roznica, tuple(cte.data_komplekta, cte.data_otsechki))						AS kommentarii_roznica					-- V
	,argMax(cte.kolichestvo_dolg_total, tuple(cte.data_komplekta, cte.data_otsechki))					AS kolichestvo_dolg_total		-- !!!!!!!!!!!!!! Добавить
	,argMax(cte.norma_days_dostavki_iz_voronezha, tuple(cte.data_komplekta, cte.data_otsechki))			AS norma_days_dostavki_iz_voronezha		-- V
	-- mg-28.09.2026 - Новое поле -----------------------------------------------------------------------------------------------------------
	,argMax(cte.order_deficit_info, tuple(cte.data_komplekta, cte.data_otsechki))						AS self_order_deficit_info
FROM
	cte
GROUP BY
	cte.batch_id_dttm																		
	,cte.batch_id_str																		
	,cte.create_dttm												
	,cte.date_id													
	,cte.order_id	
