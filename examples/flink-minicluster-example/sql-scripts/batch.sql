/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

CREATE TABLE orders (
  product_id   INT,
  price        DECIMAL(10,2)
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '10000',
  'fields.product_id.min' = '1',
  'fields.product_id.max' = '5',
  'fields.price.min' = '1',
  'fields.price.max' = '100'
);

CREATE TABLE product_totals (
  product_id   INT,
  order_count  BIGINT,
  revenue      DECIMAL(38,2)
) WITH (
  'connector' = 'print'
);

INSERT INTO product_totals
SELECT product_id, COUNT(*), SUM(price)
FROM orders
GROUP BY product_id;
