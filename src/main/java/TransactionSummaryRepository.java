package com.jpmc.midascore.repository;

import com.jpmc.midascore.entity.TransactionRecord;
import org.springframework.data.repository.CrudRepository;

public interface TransactionSummaryRepository extends CrudRepository<TransactionRecord, Long> {
}